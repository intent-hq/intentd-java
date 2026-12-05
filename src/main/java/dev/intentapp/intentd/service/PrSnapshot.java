package dev.intentapp.intentd.service;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.Pull;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitRemoteUrl.RepoRef;
import dev.intentapp.intentd.service.PrOverlap.Listing;
import dev.intentapp.intentd.store.Store;

/**
 * {@code ws.pr.snapshot} ({@code pr_state}) over the original's per-signal
 * read ({@code fetch_pr_full}'s fallback: the REST pull, the GraphQL
 * merge-requirement probe with every check page and the base branch rules,
 * the reviews, the review decision, the review threads and the conversation
 * comments) and the merge-requirements checklist of {@code pr_ops.rs}.
 * Reads go through the PR cache the monitors share ({@code
 * prCache.maxAgeSeconds}); {@code pausedUntil} names the global forge
 * rate-limit pause while it holds. Port difference: no folded one-request
 * observation (the live base tip for {@code requirements.ancestry} comes from
 * the merge-requirements read).
 */
final class PrSnapshot {
    static final Duration CHECKS_NOT_STARTED_AFTER = Duration.ofMinutes(15);

    static final String MERGE_REQUIREMENTS_QUERY =
            """

            query GetMergeRequirements($owner: String!, $repo: String!, $prNumber: Int!, $checksCursor: String) {
              repository(owner: $owner, name: $repo) {
                pullRequest(number: $prNumber) {
                  headRefOid
                  baseRefName
                  baseRef { target { oid } }
                  headRepository { id }
                  mergeStateStatus
                  isInMergeQueue
                  mergeQueueEntry {
                    position
                    state
                    enqueuedAt
                    estimatedTimeToMerge
                    mergeQueue { entries { totalCount } }
                    headCommit {
                      statusCheckRollup {
                        contexts(first: 100) {
                          nodes {
                            __typename
                            ... on CheckRun { name conclusion completedAt detailsUrl }
                            ... on StatusContext { context state createdAt targetUrl }
                          }
                        }
                      }
                    }
                  }
                  timelineItems(last: 1, itemTypes: [REMOVED_FROM_MERGE_QUEUE_EVENT]) {
                    nodes {
                      ... on RemovedFromMergeQueueEvent {
                        createdAt
                        reason
                      }
                    }
                  }
                  reviewDecision
                  baseRefName
                  commits(last: 1) {
                    nodes {
                      commit {
                        oid
                        committedDate
                        statusCheckRollup {
                          contexts(first: 100, after: $checksCursor) {
                            pageInfo { hasNextPage endCursor }
                            totalCount
                            nodes {
                              __typename
                              ... on CheckRun {
                                name
                                status
                                conclusion
                                startedAt
                                detailsUrl
                                isRequired(pullRequestNumber: $prNumber)
                              }
                              ... on StatusContext {
                                context
                                state
                                targetUrl
                                isRequired(pullRequestNumber: $prNumber)
                              }
                            }
                          }
                        }
                      }
                    }
                  }
                }
              }
            }
            """;

    static final String REVIEW_DECISION_QUERY =
            """

            query GetReviewDecision($owner: String!, $repo: String!, $prNumber: Int!) {
              repository(owner: $owner, name: $repo) {
                pullRequest(number: $prNumber) {
                  reviewDecision
                }
              }
            }
            """;

    private final Store store;
    private final SecretStore secrets;
    private final SettingsService settings;

    PrSnapshot(Store store, SecretStore secrets, SettingsService settings) {
        this.store = store;
        this.secrets = secrets;
        this.settings = settings;
    }

    // ---- the shared PR cache (pr_monitor.rs PrCache) ---------------------------------------

    /**
     * {@code MIN_PR_CACHE_MAX_AGE_SECONDS} / {@code
     * MAX_PR_CACHE_MAX_AGE_SECONDS}.
     */
    static final long MIN_CACHE_MAX_AGE_SECONDS = 10;

    static final long MAX_CACHE_MAX_AGE_SECONDS = 600;

    private record Cached(Read read, long atNanos) {}

    private static final Map<String, Cached> CACHE = new ConcurrentHashMap<>();

    private static String cacheKey(String owner, String repo, long number) {
        return owner.toLowerCase(Locale.ROOT)
                + "/"
                + repo.toLowerCase(Locale.ROOT)
                + "#"
                + number;
    }

    /**
     * {@code PrReadPolicy::REFRESH} / {@code Poll}: a full read, stored for the
     * on-demand readers and sibling monitors.
     */
    static Read refresh(GitHub gh, String owner, String repo,
                        long number) {
        Read r = fullRead(gh, owner, repo, number);
        long now = System.nanoTime();
        CACHE.put(cacheKey(owner, repo, number), new Cached(copy(r), now));
        if (CACHE.size() > 256) {
            CACHE.values().removeIf(c -> now - c.atNanos() > Duration.ofSeconds(MAX_CACHE_MAX_AGE_SECONDS).toNanos());
        }
        return r;
    }

    /**
     * {@code PrReadPolicy::Serve}: the cached read when a read (a monitor poll,
     * a registration, an earlier snapshot) refreshed it within {@code maxAge},
     * else a full read.
     */
    static Read served(GitHub gh, String owner, String repo,
                       long number, Duration maxAge) {
        Cached c = CACHE.get(cacheKey(owner, repo, number));
        if (c != null && System.nanoTime() - c.atNanos() < maxAge.toNanos()) {
            return copy(c.read());
        }
        return refresh(gh, owner, repo, number);
    }

    /** A cached read younger than {@code maxAge}, or null. */
    static Read cachedWithin(String owner, String repo, long number,
            Duration maxAge) {
        Cached c = CACHE.get(cacheKey(owner, repo, number));
        return c != null && System.nanoTime() - c.atNanos() < maxAge.toNanos()
                ? copy(c.read())
                : null;
    }

    static void clearCache() {
        CACHE.clear();
    }

    /** Readers mutate the requirement maps, so every reader gets its own copy. */
    @SuppressWarnings("unchecked")
    static Read copy(Read r) {
        return new Read(
                r.pr(),
                (Map<String, Object>) deepCopy(r.requirements()),
                r.reviewCommentCount(),
                r.conversationCount(),
                r.checkRunsKnown(),
                (List<Map<String, Object>>) deepCopy(r.statusChecks()),
                r.ejectionKnown(),
                r.evidenceHead(),
                r.evidenceCommittedAt(),
                r.checksRequired());
    }

    static Object deepCopy(Object v) {
        if (v instanceof Map<?, ?> m) {
            var out = new LinkedHashMap<Object, Object>();
            m.forEach((k, x) -> out.put(k, deepCopy(x)));
            return out;
        }
        if (v instanceof List<?> l) {
            var out = new ArrayList<Object>(l.size());
            for (Object x : l) {
                out.add(deepCopy(x));
            }
            return out;
        }
        return v;
    }

    /** {@code pr_cache_max_age}: {@code prCache.maxAgeSeconds}, clamped. */
    Duration cacheMaxAge() {
        Object v = settings == null ? null : settings.effective("prCache.maxAgeSeconds");
        long secs = v instanceof Long l ? l : 60;
        return Duration.ofSeconds(Math.clamp(secs, MIN_CACHE_MAX_AGE_SECONDS, MAX_CACHE_MAX_AGE_SECONDS));
    }

    // ---- signals ---------------------------------------------------------------------------

    /** One rollup context: a check run or a commit status. */
    record Rollup(String name, boolean statusContext, String state,
                  boolean required, String url, String startedAt) {}

    /** {@code MergeRequirementSignals}. */
    static final class Signals {
        String mergeStateStatus;
        String reviewDecision;
        List<Rollup> checks = new ArrayList<>();
        boolean checksKnown;
        String checksHeadSha;
        String headCommittedAt;
        Map<String, Object> branchRules;
        Boolean isInMergeQueue;
        Map<String, Object> removal;
        Map<String, Object> queueEntry;

        /**
         * {@code PrAncestryIdentity}: live base tip, head and target branch
         * (null: unknown).
         */
        String[] ancestry;
    }

    /**
     * {@code parse_ancestry_identity}: base tip, head SHA and target branch,
     * when all are valid.
     */
    static String[] ancestryIdentity(Object pr) {
        String base = str(GitHub.at(pr, "baseRef", "target", "oid"));
        String head = str(GitHub.at(pr, "headRefOid"));
        String target = str(GitHub.at(pr, "baseRefName"));
        String headRepo = str(GitHub.at(pr, "headRepository", "id"));
        if (!fullSha(base)
                || !fullSha(head)
                || target == null
                || target.isEmpty()) {
            return null;
        }
        return new String[] {base, head, target, headRepo};
    }

    private static boolean fullSha(String s) {
        return s != null && s.length() == 40 && s.chars().allMatch(c -> Character.digit(c, 16) >= 0 && c < 0x80);
    }

    /**
     * {@code pr_ancestry}: GitHub's compare of the live base tip with the
     * head ({@code behind_by}); unknown when the answer has no count.
     */
    static Map<String, Object> ancestry(GitHub gh, String owner, String repo,
            String[] identity) {
        var params = new ArrayList<String[]>();
        params.add(new String[] {"per_page", "1"});
        params.add(new String[] {"page", "1"});
        Object v = gh.get(GitHub.repoPath(owner, repo, "/compare/" + identity[0] + "..." + identity[1]), params);
        if (GitHub.at(v, "behind_by") instanceof Long behind && behind >= 0) {
            var m = new LinkedHashMap<String, Object>();
            m.put("status", "known");
            m.put("baseSha", identity[0]);
            m.put("headSha", identity[1]);
            m.put("behindBy", behind);
            return m;
        }
        return Map.of("status", "unknown");
    }

    static String str(Object v) {
        return v instanceof String s ? s : null;
    }

    /** {@code derive_status_context_state}. */
    static String statusContextState(String state) {
        return switch (state) {
            case "SUCCESS" -> "success";
            case "EXPECTED", "PENDING" -> "pending";
            default -> "failure";
        };
    }

    /** {@code map_rollup_context}. */
    static Rollup rollup(Object node) {
        if (!(node instanceof Map<?, ?> v)) {
            return null;
        }
        boolean required = Boolean.TRUE.equals(v.get("isRequired"));
        String type = str(v.get("__typename"));
        if ("StatusContext".equals(type)) {
            return new Rollup(
                    GitHub.orEmpty(str(v.get("context"))),
                    true,
                    statusContextState(GitHub.orEmpty(str(v.get("state")))),
                    required,
                    str(v.get("targetUrl")),
                    null);
        }
        if ("CheckRun".equals(type)) {
            String status = ModelNames.asciiLower(GitHub.orEmpty(str(v.get("status"))));
            String conclusion = str(v.get("conclusion")) == null ? null : ModelNames.asciiLower(str(v.get("conclusion")));
            return new Rollup(GitHub.orEmpty(str(v.get("name"))), false, GitHubMethods.checkState(status, conclusion),
                    required, str(v.get("detailsUrl")), str(v.get("startedAt")));
        }
        return null;
    }

    private static Map<String, Object> vars(String owner, String repo, long number,
            String cursor, boolean withCursor) {
        var m = new LinkedHashMap<String, Object>();
        m.put("owner", owner);
        m.put("repo", repo);
        m.put("prNumber", number);
        if (withCursor) {
            m.put("checksCursor", cursor);
        }
        return m;
    }

    /** {@code without_merge_queue_selections}. */
    static String withoutMergeQueue(String query) {
        int start = query.indexOf("      mergeQueueEntry {");
        int end = query.indexOf("      reviewDecision");
        String q = start >= 0 && end > start
                ? query.substring(0, start) + query.substring(end)
                : query;
        return q.replace("      isInMergeQueue\n", "");
    }

    /** {@code graphql_tolerating_merge_queue_schema}. */
    static Object graphqlTolerant(GitHub gh, String query, Map<String, Object> vars) {
        try {
            return gh.graphql(query, vars);
        } catch (ScError e) {
            String msg = e.kind == Kind.API ? e.detail.toLowerCase(Locale.ROOT) : "";
            if (!msg.contains("mergequeue") && !msg.contains("merge_queue")) {
                throw e;
            }
            return gh.graphql(withoutMergeQueue(query), vars);
        }
    }

    /**
     * {@code graphql_with_all_checks}: every check page under one head, or an
     * error.
     */
    @SuppressWarnings("unchecked")
    static Object allChecks(GitHub gh, String owner, String repo,
                            long number) {
        Object data = graphqlTolerant(gh, MERGE_REQUIREMENTS_QUERY, vars(owner, repo, number, null, true));
        Object commit = GitHub.at(data, "repository", "pullRequest", "commits", "nodes") instanceof List<?> l && !l.isEmpty()
                ? GitHub.at(l.getFirst(), "commit")
                : null;
        if (GitHub.at(commit, "statusCheckRollup") == null) {
            return data;
        }
        String head = str(GitHub.at(data, "repository", "pullRequest", "headRefOid"));
        if (head == null || head.isEmpty()) {
            throw new ScError(Kind.DECODE, "incomplete PR check observation: missing head");
        }
        Object page = data;
        String[] firstIdentity = ancestryIdentity(GitHub.at(data, "repository", "pullRequest"));
        var contexts = new ArrayList<Object>();
        var cursors = new HashSet<String>();
        Long expected = null;
        for (int i = 0; i < 100; i++) {
            Object pcommit = GitHub.at(page, "repository", "pullRequest", "commits", "nodes") instanceof List<?> pl && !pl.isEmpty()
                    ? GitHub.at(pl.getFirst(), "commit")
                    : null;
            if (!Arrays.equals(ancestryIdentity(GitHub.at(page, "repository", "pullRequest")), firstIdentity) && GitHub.at(data, "repository", "pullRequest") instanceof Map<?, ?> prNode) {
                // A moving base, retarget or changed fork must not attach a comparison to mixed observations.
                ((Map<String, Object>) prNode).remove("baseRef");
            }
            if (!head.equals(str(GitHub.at(page, "repository", "pullRequest", "headRefOid"))) || !head.equals(str(GitHub.at(pcommit, "oid")))) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: head changed during collection");
            }
            Object connection = GitHub.at(pcommit, "statusCheckRollup", "contexts");
            if (connection == null) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: missing connection");
            }
            if (!(GitHub.at(connection, "nodes") instanceof List<?> nodes)) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: missing nodes");
            }
            if (nodes.stream().anyMatch(n -> rollup(n) == null)) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: unreadable context");
            }
            if (!(GitHub.at(connection, "totalCount") instanceof Long total)) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: missing total count");
            }
            if (expected == null) {
                expected = total;
            } else if (!expected.equals(total)) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: context count changed during collection");
            }
            contexts.addAll(nodes);
            if (!(GitHub.at(connection, "pageInfo", "hasNextPage") instanceof Boolean more)) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: missing page info");
            }
            if (!more) {
                if (contexts.size() != total) {
                    throw new ScError(Kind.DECODE, "incomplete PR check observation: context count does not match collected pages");
                }
                ((Map<String, Object>) GitHub.at(commit, "statusCheckRollup", "contexts")).put("nodes", contexts);
                return data;
            }
            String cursor = str(GitHub.at(connection, "pageInfo", "endCursor"));
            if (cursor == null || cursor.isEmpty()) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: missing continuation cursor");
            }
            if (!cursors.add(cursor)) {
                throw new ScError(Kind.DECODE, "incomplete PR check observation: repeated continuation cursor");
            }
            if (cursors.size() == 100) {
                break;
            }
            page = graphqlTolerant(gh, MERGE_REQUIREMENTS_QUERY, vars(owner, repo, number, cursor, true));
        }
        throw new ScError(Kind.DECODE, "incomplete PR check observation: page limit exceeded");
    }

    /** {@code parse_review_decision}. */
    static String reviewDecision(Object data) {
        String d = str(GitHub.at(data, "repository", "pullRequest", "reviewDecision"));
        return d != null && List.of("APPROVED", "CHANGES_REQUESTED", "REVIEW_REQUIRED").contains(d)
                ? d
                : null;
    }

    /** {@code merge_requirements} (the GitHub probe) with the branch rules. */
    static Signals signals(GitHub gh, String owner, String repo,
                           long number) {
        Object data = allChecks(gh, owner, repo, number);
        Object pr = GitHub.at(data, "repository", "pullRequest");
        var s = new Signals();
        s.mergeStateStatus = str(GitHub.at(pr, "mergeStateStatus"));
        s.reviewDecision = reviewDecision(data);
        s.ancestry = ancestryIdentity(pr);
        Object commit = GitHub.at(pr, "commits", "nodes") instanceof List<?> l && !l.isEmpty()
                ? GitHub.at(l.getFirst(), "commit")
                : null;
        if (GitHub.at(commit, "statusCheckRollup", "contexts", "nodes") instanceof List<?> nodes) {
            s.checksKnown = true;
            for (Object n : nodes) {
                Rollup r = rollup(n);
                if (r != null) {
                    s.checks.add(r);
                }
            }
        }
        s.checksHeadSha = str(GitHub.at(pr, "headRefOid"));
        if (s.checksHeadSha != null && s.checksHeadSha.equals(str(GitHub.at(commit, "oid")))) {
            String date = str(GitHub.at(commit, "committedDate"));
            s.headCommittedAt = date == null || date.isEmpty()
                    ? null
                    : date;
        }
        s.isInMergeQueue = GitHub.at(pr, "isInMergeQueue") instanceof Boolean b ? b : null;
        if (GitHub.at(pr, "timelineItems", "nodes") instanceof List<?> nodes) {
            for (int i = nodes.size() - 1; i >= 0; i--) {
                if (str(GitHub.at(nodes.get(i), "createdAt")) instanceof String at) {
                    var removal = new LinkedHashMap<String, Object>();
                    removal.put("at", at);
                    removal.put("reason", str(GitHub.at(nodes.get(i), "reason")));
                    s.removal = removal;
                    break;
                }
            }
        }
        s.queueEntry = queueEntry(GitHub.at(pr, "mergeQueueEntry"));
        String base = str(GitHub.at(pr, "baseRefName"));
        if (base != null && !base.isEmpty()) {
            try {
                s.branchRules = branchRules(gh, owner, repo, base);
            } catch (ScError e) {
                if (e.kind == Kind.RATE_LIMITED) {
                    throw e;
                }
            }
        }
        return s;
    }

    /** {@code parse_merge_queue_entry}. */
    static Map<String, Object> queueEntry(Object entry) {
        if (!(GitHub.at(entry, "position") instanceof Long position) || position < 0 || position > 0xffffffffL) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("position", position);
        if (GitHub.at(entry, "mergeQueue", "entries", "totalCount") instanceof Long n && n >= 0 && n <= 0xffffffffL) {
            m.put("queueSize", n);
        }
        if (str(GitHub.at(entry, "state")) instanceof String st) {
            m.put("state", ModelNames.asciiLower(st));
        }
        if (str(GitHub.at(entry, "enqueuedAt")) instanceof String at) {
            m.put("enqueuedAt", at);
        }
        if (GitHub.at(entry, "estimatedTimeToMerge") instanceof Long eta && eta >= 0) {
            m.put("estimatedTimeToMerge", eta);
        }
        var failed = failedCheck(entry);
        if (failed != null) {
            m.put("failedCheck", failed);
        }
        return m;
    }

    /** {@code parse_merge_group_failed_check}: the earliest failing context. */
    static Map<String, Object> failedCheck(Object entry) {
        if (!(GitHub.at(entry, "headCommit", "statusCheckRollup", "contexts", "nodes") instanceof List<?> nodes)) {
            return null;
        }
        var failing = List.of("failure", "timed_out", "cancelled", "startup_failure", "action_required", "error");
        String[] best = null;
        for (Object node : nodes) {
            String type = str(GitHub.at(node, "__typename"));
            String name;
            String conclusion;
            String at;
            String url;
            if ("CheckRun".equals(type)) {
                name = str(GitHub.at(node, "name"));
                conclusion = str(GitHub.at(node, "conclusion"));
                at = str(GitHub.at(node, "completedAt"));
                url = str(GitHub.at(node, "detailsUrl"));
            } else if ("StatusContext".equals(type)) {
                name = str(GitHub.at(node, "context"));
                conclusion = str(GitHub.at(node, "state"));
                at = str(GitHub.at(node, "createdAt"));
                url = str(GitHub.at(node, "targetUrl"));
            } else {
                continue;
            }
            if (name == null || conclusion == null) {
                continue;
            }
            conclusion = ModelNames.asciiLower(conclusion);
            if (!failing.contains(conclusion)) {
                continue;
            }
            String[] cand = {at, name, conclusion, url};
            if (best == null || failedKey(cand).compareTo(failedKey(best)) < 0) {
                best = cand;
            }
        }
        if (best == null) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("name", best[1]);
        m.put("conclusion", best[2]);
        if (best[3] != null && !best[3].isEmpty()) {
            m.put("url", best[3]);
        }
        return m;
    }

    /** The min key ({@code at.is_none(), at, conclusion == "cancelled"}). */
    private static String failedKey(String[] c) {
        return (c[0] == null ? "1" : "0")
                + (c[0] == null ? "" : c[0])
                + "\u0000"
                + (c[2].equals("cancelled") ? "1" : "0");
    }

    /**
     * {@code branch_rules}: the base branch's rulesets ({@code GET
     * /rules/branches/{b}}).
     */
    static Map<String, Object> branchRules(GitHub gh, String owner, String repo,
            String branch) {
        Object v = gh.get(GitHub.repoPath(owner, repo, "/rules/branches/" + GitHubMethods.encodePathSegments(branch)), null);
        if (!(v instanceof List<?> items)) {
            throw new ScError(Kind.DECODE, "incomplete branch rules response");
        }
        Long approvals = null;
        Boolean resolution = null;
        var required = new ArrayList<String>();
        for (Object item : items) {
            String type = str(GitHub.at(item, "type"));
            if (type == null) {
                throw new ScError(Kind.DECODE, "incomplete branch rules response");
            }
            Object params = GitHub.at(item, "parameters");
            if (type.equals("pull_request")) {
                if (!(GitHub.at(params, "required_approving_review_count") instanceof Long count) || count < 0 || !(GitHub.at(params, "required_review_thread_resolution") instanceof Boolean res)) {
                    throw new ScError(Kind.DECODE, "incomplete branch rules response");
                }
                long c = Math.min(count, 0xffffffffL);
                approvals = approvals == null ? c : Math.max(approvals, c);
                resolution = (resolution != null && resolution) || res;
            } else if (type.equals("required_status_checks")) {
                if (!(GitHub.at(params, "required_status_checks") instanceof List<?> checks)) {
                    throw new ScError(Kind.DECODE, "incomplete branch rules response");
                }
                for (Object c : checks) {
                    if (!(GitHub.at(c, "context") instanceof String ctx)) {
                        throw new ScError(Kind.DECODE, "incomplete branch rules response");
                    }
                    if (!required.contains(ctx)) {
                        required.add(ctx);
                    }
                }
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("requiredApprovingReviewCount", approvals);
        m.put("requiredConversationResolution", resolution);
        m.put("requiredStatusChecks", required);
        return m;
    }

    // ---- reviews and threads ---------------------------------------------------------------

    /** {@code Review}: author, verdict, submitted time, id, commit. */
    record Review(String author, String verdict, String submittedAt,
                  String id, String commitSha) {}

    /** {@code list_reviews}: up to ten pages of 100 ({@code map_review}). */
    static List<Review> reviews(GitHub gh, String owner, String repo,
            long number) {
        var out = new ArrayList<Review>();
        for (int page = 1; ; page++) {
            var params = new ArrayList<String[]>();
            params.add(new String[] {"per_page", "100"});
            params.add(new String[] {"page", Integer.toString(page)});
            var items = GitHub.array(gh.get(GitHub.repoPath(owner, repo, "/pulls/" + number + "/reviews"), params));
            for (Object item : items) {
                var r = GitHub.obj(item);
                String state = GitHub.orEmpty(str(r.get("state")));
                String verdict = switch (state) {
                    case "APPROVED" -> "approve";
                    case "CHANGES_REQUESTED" -> "request_changes";
                    default -> "comment";
                };
                String commit = str(r.get("commit_id"));
                out.add(
                        new Review(
                                GitHub.loginOf(r.get("user")),
                                verdict,
                                GitHub.orEmpty(str(r.get("submitted_at"))),
                                r.get("id") instanceof Long id && id >= 0
                                        ? id.toString()
                                        : null,
                                commit == null || commit.isEmpty()
                                        ? null
                                        : commit));
            }
            if (!(page < 10 && items.size() == 100)) {
                return out;
            }
        }
    }

    /**
     * {@code aggregate_reviews}: each reviewer's latest approve or
     * request-changes.
     */
    static long[] aggregate(List<Review> reviews) {
        var order = new ArrayList<String>();
        var latest = new HashMap<String, Review>();
        for (Review r : reviews) {
            if (!r.verdict().equals("approve") && !r.verdict().equals("request_changes")) {
                continue;
            }
            Review prev = latest.get(r.author());
            if (prev == null) {
                order.add(r.author());
                latest.put(r.author(), r);
            } else if (r.submittedAt().compareTo(prev.submittedAt()) > 0) {
                latest.put(r.author(), r);
            }
        }
        long approvals = 0;
        long changes = 0;
        for (String login : order) {
            switch (latest.get(login).verdict()) {
                case "approve" -> approvals++;
                case "request_changes" -> changes++;
                default -> {}
            }
        }
        return new long[] {approvals, changes};
    }

    /**
     * {@code latest_reviews}: each non-author reviewer's latest review, newest
     * first.
     */
    static List<Object> latestReviews(List<Review> reviews, String headSha, String prAuthor) {
        var latest = new LinkedHashMap<String, Review>();
        for (Review r : reviews) {
            boolean actionable = r.verdict().equals("approve") || r.verdict().equals("request_changes");
            if (r.author().equals(prAuthor) || !(actionable || !r.submittedAt().isEmpty())) {
                continue;
            }
            Review prev = latest.get(r.author());
            boolean replace;
            if (prev == null) {
                replace = true;
            } else {
                boolean pa = prev.verdict().equals("approve") || prev.verdict().equals("request_changes");
                if (!pa && actionable) {
                    replace = true;
                } else if (pa && !actionable) {
                    replace = false;
                } else {
                    replace = r.submittedAt().compareTo(prev.submittedAt()) > 0;
                }
            }
            if (replace) {
                latest.put(r.author(), r);
            }
        }
        var list = new ArrayList<>(latest.values());
        list.sort(Comparator.comparing(Review::submittedAt)
                .reversed()
                .thenComparing(Review::author));
        var out = new ArrayList<Object>();
        String head = headSha == null || headSha.isEmpty()
                ? null
                : headSha;
        for (Review r : list) {
            var m = new LinkedHashMap<String, Object>();
            m.put("reviewer", r.author());
            m.put("state", switch (r.verdict()) {
                case "approve" -> "approved";
                case "request_changes" -> "changes_requested";
                default -> "commented";
            });
            m.put("submittedAt", r.submittedAt());
            if (r.commitSha() != null) {
                m.put("commitSha", r.commitSha());
            }
            if (r.commitSha() != null && head != null) {
                m.put("onCurrentHead", r.commitSha().equals(head));
            }
            if (r.id() != null) {
                m.put("id", r.id());
            }
            out.add(m);
        }
        return out;
    }

    /**
     * {@code read_review_thread_tally}: (review comments, unresolved threads or
     * null, complete) from the GraphQL threads, else the REST comments.
     */
    static Object[] threadTally(GitHub gh, String owner, String repo,
            long number) {
        try {
            long comments = 0;
            long unresolved = 0;
            String cursor = null;
            for (int page = 0; page < 10; page++) {
                var vars = new LinkedHashMap<String, Object>();
                vars.put("owner", owner);
                vars.put("repo", repo);
                vars.put("prNumber", number);
                vars.put("first", 100L);
                vars.put("after", cursor);
                Object threads = GitHub.at(gh.graphql(GitHubMethods.REVIEW_THREADS_QUERY, vars),
                        "repository", "pullRequest", "reviewThreads");
                Object nodes = GitHub.at(threads, "nodes");
                for (Object t : nodes == null ? List.of() : GitHub.array(nodes)) {
                    GitHub.obj(t);
                    if (GitHub.at(t, "comments", "nodes") instanceof List<?> cs) {
                        comments += cs.size();
                    }
                    if (!Boolean.TRUE.equals(GitHub.at(t, "isResolved"))) {
                        unresolved++;
                    }
                }
                boolean more = Boolean.TRUE.equals(GitHub.at(threads, "pageInfo", "hasNextPage"));
                cursor = str(GitHub.at(threads, "pageInfo", "endCursor"));
                if (!more || cursor == null) {
                    break;
                }
            }
            return new Object[] {comments, unresolved, true};
        } catch (ScError e) {
            if (e.kind == Kind.RATE_LIMITED) {
                throw e;
            }
        }
        try {
            long comments = 0;
            for (int page = 1; page <= 10; page++) {
                var params = new ArrayList<String[]>();
                params.add(new String[] {"per_page", "100"});
                params.add(new String[] {"page", Integer.toString(page)});
                params.add(new String[] {"sort", "created"});
                params.add(new String[] {"direction", "desc"});
                var rows = GitHub.array(gh.get(GitHub.repoPath(owner, repo, "/pulls/" + number + "/comments"), params));
                comments += rows.size();
                if (rows.size() < 100) {
                    break;
                }
            }
            return new Object[] {comments, null, false};
        } catch (ScError e) {
            if (e.kind == Kind.RATE_LIMITED) {
                throw e;
            }
            return new Object[] {0L, null, false};
        }
    }

    // ---- checks ----------------------------------------------------------------------------

    static String checkStatusWord(String state) {
        return switch (state) {
            case "pending" -> "pending";
            case "success", "neutral" -> "passed";
            case "skipped" -> "skipped";
            default -> "failed";
        };
    }

    static int severity(String state) {
        return switch (checkStatusWord(state)) {
            case "failed" -> 2;
            case "pending" -> 1;
            default -> 0;
        };
    }

    static int rank(String state) {
        return switch (state) {
            case "pending" -> 5;
            case "failure" -> 4;
            case "success" -> 3;
            case "neutral" -> 2;
            case "skipped" -> 1;
            default -> 0;
        };
    }

    static Instant parseIso(String s) {
        if (s == null) {
            return null;
        }
        try {
            return Instant.parse(s);
        } catch (DateTimeParseException e) {
            try {
                return OffsetDateTime.parse(s).toInstant();
            } catch (DateTimeParseException e2) {
                return null;
            }
        }
    }

    static String bareLink(String url) {
        int cut = url.length();
        for (char c : new char[] {'?', '#'}) {
            int i = url.indexOf(c);
            if (i >= 0 && i < cut) {
                cut = i;
            }
        }
        String s = url.substring(0, cut);
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        return s;
    }

    /** {@code github_check_run_id}: (host, id) of a job or check-run link. */
    static String[] checkRunId(String url) {
        String bare = bareLink(url);
        String[] parts = bare.split("/", -1);
        if (parts.length < 3) {
            return null;
        }
        String host = parts[2];
        if (parts.length < 3) {
            return null;
        }
        String id = parts[parts.length - 1];
        String kind = parts[parts.length - 2];
        String parent = parts[parts.length - 3];
        boolean numeric = !id.isEmpty() && id.chars().allMatch(c -> c >= '0' && c <= '9');
        return numeric
                        && (kind.equals("job") || (kind.equals("runs") && !parent.equals("actions")))
                ? new String[] {host, id}
                : null;
    }

    /** {@code check_run_identity}: (non-GitHub, host, id or bare link). */
    static Object[] identity(String url) {
        String[] id = url == null ? null : checkRunId(url);
        return id != null ? new Object[] {false, id[0], id[1]} : new Object[] {true, "",
                url == null ? "" : bareLink(url)};
    }

    /** The Rust tuple order of {@code (live_key, check_run_identity)}. */
    static int compareSignal(Rollup a, Rollup b) {
        int c = Boolean.compare(a.state().equals("pending"),
                b.state().equals("pending"));
        if (c != 0) {
            return c;
        }
        Instant ia = parseIso(a.startedAt());
        Instant ib = parseIso(b.startedAt());
        if (ia == null || ib == null) {
            c = Boolean.compare(ia != null, ib != null);
        } else {
            c = ia.compareTo(ib);
        }
        if (c != 0) {
            return c;
        }
        c = Integer.compare(rank(a.state()), rank(b.state()));
        if (c != 0) {
            return c;
        }
        Object[] x = identity(a.url());
        Object[] y = identity(b.url());
        c = Boolean.compare((Boolean) x[0], (Boolean) y[0]);
        if (c != 0) {
            return c;
        }
        c = ((String) x[1]).compareTo((String) y[1]);
        return c != 0 ? c : ((String) x[2]).compareTo((String) y[2]);
    }

    /**
     * {@code dedupe_checks}: one item per name, the most severe live kind
     * reported.
     */
    static List<Map<String, Object>> dedupe(List<Rollup> runs) {
        var order = new ArrayList<String>();
        var required = new HashMap<String, Boolean>();
        var run = new HashMap<String, Rollup>();
        var status = new HashMap<String, Rollup>();
        for (Rollup r : runs) {
            if (!required.containsKey(r.name())) {
                order.add(r.name());
                required.put(r.name(), false);
            }
            required.put(r.name(), required.get(r.name()) || r.required());
            var slot = r.statusContext() ? status : run;
            Rollup held = slot.get(r.name());
            if (held == null || compareSignal(r, held) > 0) {
                slot.put(r.name(), r);
            }
        }
        var out = new ArrayList<Map<String, Object>>();
        for (String name : order) {
            Rollup reported = run.get(name);
            Rollup s = status.get(name);
            if (reported == null || (s != null && severity(s.state()) > severity(reported.state()))) {
                reported = s;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("name", name);
            m.put("status", checkStatusWord(reported.state()));
            m.put("required", required.get(name));
            if (reported.url() != null) {
                m.put("url", reported.url());
            }
            out.add(m);
        }
        return out;
    }

    /** {@code MergeRequirementsChecks::from_items}. */
    static Map<String, Object> checksFromItems(List<Map<String, Object>> items, boolean requiredKnown) {
        var m = new LinkedHashMap<String, Object>();
        m.put("total", (long) items.size());
        for (String word : List.of("passed", "failed", "pending", "skipped")) {
            m.put(word,
                    items.stream()
                         .filter(c -> word.equals(c.get("status")))
                         .count());
        }
        m.put("items", items);
        m.put("failingRequired", names(items, "failed"));
        m.put("pendingRequired", names(items, "pending"));
        m.put("requiredKnown", requiredKnown);
        return m;
    }

    private static List<Object> names(List<Map<String, Object>> items, String word) {
        return items.stream()
                    .filter(c -> Boolean.TRUE.equals(c.get("required")) && word.equals(c.get("status")))
                    .map(c -> c.get("name"))
                    .toList();
    }

    // ---- the checklist ---------------------------------------------------------------------

    /** {@code derive_status_state}. */
    static String statusState(Pull pr) {
        if (pr.state().equals("merged")) {
            return "merged";
        }
        if (pr.draft()) {
            return "draft";
        }
        return pr.state().equals("closed") ? "closed" : "open";
    }

    /** {@code merge_blocked_reason}. */
    static String blockedReason(String state, Boolean mergeable, String mergeableState) {
        if (state.equals("merged") || state.equals("closed")) {
            return null;
        }
        return switch (mergeableState) {
            case "dirty" -> "merge conflicts";
            case "blocked" -> "blocked by required checks or reviews";
            case "behind" -> "branch behind base";
            default -> state.equals("draft")
                    ? "draft PRs cannot be merged"
                    : Boolean.FALSE.equals(mergeable) ? "not mergeable" : null;
        };
    }

    /** {@code snapshot_review_decision}. */
    static String decision(long[] agg, String state, String provider) {
        if ("CHANGES_REQUESTED".equals(provider)) {
            return "changes_requested";
        }
        if ("APPROVED".equals(provider)) {
            return "approved";
        }
        if ("REVIEW_REQUIRED".equals(provider) && (state.equals("open") || state.equals("draft"))) {
            return "review_required";
        }
        return agg[1] > 0
                ? "changes_requested"
                : agg[0] > 0 ? "approved" : "none";
    }

    /** One full read: the PR, the checklist and the comment counts. */
    record Read(
            Pull pr,
            Map<String, Object> requirements,
            long reviewCommentCount,
            Long conversationCount,
            boolean checkRunsKnown,
            List<Map<String, Object>> statusChecks,
            boolean ejectionKnown,
            String evidenceHead,
            String evidenceCommittedAt,
            boolean checksRequired) {}

    static <T> T degrade(Supplier<T> read) {
        try {
            return read.get();
        } catch (ScError e) {
            if (e.kind == Kind.RATE_LIMITED) {
                throw e;
            }
            return null;
        }
    }

    /** {@code fetch_pr_full}'s per-signal path and {@code finish_shared_snapshot}. */
    @SuppressWarnings("unchecked")
    static Read fullRead(GitHub gh, String owner, String repo,
                         long number) {
        Pull pr;
        try {
            pr = gh.getPr(owner, repo, number);
        } catch (ScError e) {
            if (e.kind == Kind.NOT_FOUND) {
                throw RpcException.internal("PR #" + number + " not found in " + owner + "/" + repo);
            }
            throw e;
        }
        Signals signals = degrade(() -> signals(gh, owner, repo, number));
        if (signals != null && signals.checksHeadSha != null && !signals.checksHeadSha.equals(pr.headSha())) {
            signals.checksKnown = false;
            signals.checks.clear();
        }
        boolean ejectionKnown = signals != null;
        List<Review> reviews = degrade(() -> reviews(gh, owner, repo, number));
        long[] agg = aggregate(reviews == null ? List.of() : reviews);
        boolean checksRunsKnown;
        if (signals == null || signals.reviewDecision == null) {
            var vars = new LinkedHashMap<String, Object>();
            vars.put("owner", owner);
            vars.put("repo", repo);
            vars.put("prNumber", number);
            Object data = degrade(() -> gh.graphql(REVIEW_DECISION_QUERY, vars));
            String d = data == null ? null : reviewDecision(data);
            if (d != null) {
                if (signals == null) {
                    signals = new Signals();
                }
                signals.reviewDecision = d;
            }
        }
        boolean rollupKnown = signals != null && signals.checksKnown;
        String headRef = pr.headSha() != null && !pr.headSha().isEmpty()
                ? pr.headSha()
                : pr.sourceBranch().isEmpty() ? null : pr.sourceBranch();
        List<Rollup> fallback = List.of();
        if (headRef != null && !rollupKnown) {
            List<Object> runs = degrade(() -> GitHubMethods.checkRuns(gh, owner, repo, headRef));
            checksRunsKnown = runs != null;
            if (runs != null) {
                var list = new ArrayList<Rollup>();
                for (Object r : runs) {
                    var m = (Map<?, ?>) r;
                    list.add(
                            new Rollup(
                                    (String) m.get("name"),
                                    false,
                                    (String) m.get("state"),
                                    false,
                                    str(m.get("url")),
                                    null));
                }
                fallback = list;
            }
        } else {
            checksRunsKnown = true;
        }
        Object[] tally = threadTally(gh, owner, repo, number);
        var requirements = requirements(pr, signals, fallback, agg,
                (Long) tally[1]);
        String[] identity = signals == null ? null : signals.ancestry;
        if (identity != null
                && pr.state().equals("open")
                && identity[1].equals(pr.headSha())
                && identity[2].equals(pr.targetBranch())) {
            // An ordinary comparison failure is a bounded unknown, not an incomplete checklist.
            Map<String, Object> measured = degrade(() -> ancestry(gh, owner, repo, identity));
            if (measured != null) {
                requirements.put("ancestry", measured);
            }
        }
        if (reviews != null) {
            ((Map<String, Object>) requirements.get("approvals")).put("latestReviews",
                    latestReviews(reviews, pr.headSha(), pr.author()));
        }
        Long conversations = degrade(
                () -> {
                    var params = new ArrayList<String[]>();
                    params.add(new String[] {"per_page", "100"});
                    params.add(new String[] {"page", "1"});
                    params.add(new String[] {"sort", "created"});
                    params.add(new String[] {"direction", "desc"});
                    return (long) GitHub.array(gh.get(GitHub.repoPath(owner, repo, "/issues/" + number + "/comments"), params)).size();
                });
        String committedAt = signals == null ? null : signals.headCommittedAt;
        boolean sameHead = signals != null && signals.checksHeadSha != null && signals.checksHeadSha.equals(pr.headSha());
        boolean checksRequired = signals != null && signals.branchRules != null && !((List<?>) signals.branchRules.get("requiredStatusChecks")).isEmpty();
        List<Map<String, Object>> statusChecks = signals != null && signals.checksKnown
                ? dedupe(signals.checks.stream()
                                .filter(Rollup::statusContext)
                                .toList())
                : null;
        return new Read(
                pr,
                requirements,
                (Long) tally[0],
                conversations,
                checksRunsKnown,
                statusChecks,
                ejectionKnown,
                sameHead ? pr.headSha() : null,
                sameHead ? committedAt : null,
                checksRequired);
    }

    /** {@code checks_not_started}. */
    static Map<String, Object> checksNotStarted(Map<String, Object> req, boolean checksObserved, String headSha,
            String committedAt, boolean checksRequired, Instant now) {
        String mss = str(req.get("mergeStateStatus"));
        boolean conflictFree = Boolean.TRUE.equals(req.get("mergeable"))
                && !Boolean.TRUE.equals(req.get("hasConflicts"))
                && (mss == null || (!mss.equalsIgnoreCase("UNKNOWN") && !mss.equalsIgnoreCase("DIRTY")));
        if (!"open".equals(req.get("state"))
                || !conflictFree
                || !checksObserved
                || (Long) ((Map<?, ?>) req.get("checks")).get("total") != 0
                || !checksRequired) {
            return null;
        }
        if (headSha == null || headSha.isEmpty() || committedAt == null) {
            return null;
        }
        Instant committed = parseIso(committedAt);
        if (committed == null || Duration.between(committed, now).compareTo(CHECKS_NOT_STARTED_AFTER) < 0) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("headSha", headSha);
        m.put("headCommittedAt", committedAt);
        m.put("thresholdMinutes", CHECKS_NOT_STARTED_AFTER.toMinutes());
        return m;
    }

    /** {@code merge_requirements}: the checklist from the pull and the signals. */
    static Map<String, Object> requirements(Pull pr, Signals signals, List<Rollup> fallback,
            long[] agg, Long unresolved) {
        String state = statusState(pr);
        String mergeableState = pr.mergeableState() == null ? "unknown" : pr.mergeableState();
        String mss = signals == null ? null : signals.mergeStateStatus;
        String raw = mss == null ? "" : mss;
        boolean conflicts = mergeableState.equals("dirty") || raw.equals("DIRTY");
        boolean behind = mergeableState.equals("behind") || raw.equals("BEHIND");
        Boolean updateRequired = null;
        if (behind) {
            updateRequired = true;
        } else {
            var statuses = new ArrayList<String>();
            if (pr.mergeableState() != null) {
                statuses.add(pr.mergeableState());
            }
            if (mss != null) {
                statuses.add(mss);
            }
            if (!statuses.isEmpty() && statuses.stream().allMatch(s -> List.of("CLEAN", "UNSTABLE", "HAS_HOOKS").contains(s.toUpperCase(Locale.ROOT)))) {
                updateRequired = false;
            }
        }
        boolean rollupKnown = signals != null && signals.checksKnown;
        var items = dedupe(rollupKnown ? signals.checks : fallback);
        var rules = signals == null ? null : signals.branchRules;
        var approvals = new LinkedHashMap<String, Object>();
        approvals.put("decision", decision(agg, state, signals == null ? null : signals.reviewDecision));
        approvals.put("have", agg[0]);
        if (rules != null && rules.get("requiredApprovingReviewCount") != null) {
            approvals.put("needed", rules.get("requiredApprovingReviewCount"));
        }
        approvals.put("changesRequested", agg[1]);
        var threads = new LinkedHashMap<String, Object>();
        if (unresolved != null) {
            threads.put("unresolved", unresolved);
        }
        if (rules != null && rules.get("requiredConversationResolution") != null) {
            threads.put("resolutionRequired", rules.get("requiredConversationResolution"));
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("state", state);
        m.put("isDraft", state.equals("draft"));
        m.put("hasConflicts", conflicts);
        m.put("isBehind", behind);
        m.put("ancestry", Map.of("status", "unknown"));
        if (updateRequired != null) {
            m.put("branchUpdateRequired", updateRequired);
        }
        if (pr.mergeable() != null) {
            m.put("mergeable", pr.mergeable());
        }
        m.put("checks", checksFromItems(items, rollupKnown));
        m.put("approvals", approvals);
        m.put("threads", threads);
        if (mss != null) {
            m.put("mergeStateStatus", mss);
        }
        String reason = blockedReason(state, pr.mergeable(), mergeableState);
        if (reason != null) {
            m.put("mergeBlockedReason", reason);
        }
        m.put("rulesKnown", rules != null);
        if (signals != null && Boolean.TRUE.equals(signals.isInMergeQueue)) {
            m.put("isInMergeQueue", true);
        }
        if (signals != null && signals.removal != null) {
            var removal = signals.removal;
            String why = str(removal.get("reason"));
            boolean recordsMerge = state.equals("merged") || (why != null && why.equalsIgnoreCase("merged"));
            if (!recordsMerge) {
                var ej = new LinkedHashMap<String, Object>();
                ej.put("at", removal.get("at"));
                if (why != null) {
                    ej.put("reason", why);
                }
                m.put("mergeQueueEjection", ej);
            }
        }
        if (signals != null && Boolean.TRUE.equals(signals.isInMergeQueue) && signals.queueEntry != null) {
            m.put("mergeQueue", signals.queueEntry);
        }
        return m;
    }

    // ---- ws.pr.snapshot --------------------------------------------------------------------

    /** {@code pr_state}: the compact snapshot plus the checklist. */
    @SuppressWarnings("unchecked")
    Map<String, Object> snapshot(String workspaceId, long prNumber, String repoSlug) {
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElseThrow(() -> RpcException.internal("No active PR"));
        String owner;
        String repo;
        if (repoSlug != null) {
            String t = SkillService.rustTrim(repoSlug);
            int slash = t.indexOf('/');
            if (slash <= 0 || slash == t.length() - 1 || t.indexOf('/', slash + 1) >= 0) {
                throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: repo must be an \"owner/name\" slug, got `" + repoSlug + "`", null);
            }
            owner = t.substring(0, slash);
            repo = t.substring(slash + 1);
        } else {
            owner = w.str("repository_owner");
            repo = w.str("repository_name");
            if (owner == null || repo == null) {
                throw RpcException.internal("No active PR");
            }
        }
        Read read;
        GitHub gh = GitHub.open(secrets);
        // The repository's open-PR files listing (shared per repository, see PrOverlap) is read beside
        // the PR, never after it.
        var listingRead = new CompletableFuture<Listing>();
        Thread.ofVirtual().start(() -> {
            try {
                listingRead.complete(PrOverlap.listing(gh, owner, repo));
            } catch (RuntimeException e) {
                listingRead.complete(null);
            }
        });
        try {
            read = served(gh, owner, repo, prNumber, cacheMaxAge());
        } catch (ScError e) {
            throw GitHub.toRpc(e);
        }
        Pull pr = read.pr();
        var req = read.requirements();
        var notStarted = checksNotStarted(req, read.checkRunsKnown(), read.evidenceHead(),
                read.evidenceCommittedAt(), read.checksRequired(), Instant.now());
        if (notStarted != null) {
            req.put("checksNotStarted", notStarted);
        }
        String state = statusState(pr);
        var checks = (Map<String, Object>) req.get("checks");
        var items = (List<Map<String, Object>>) checks.get("items");
        var approvals = (Map<String, Object>) req.get("approvals");
        long conversations = read.conversationCount() == null ? 0 : read.conversationCount();
        var out = new LinkedHashMap<String, Object>();
        out.put("repo", owner + "/" + repo);
        out.put("prNumber", prNumber);
        out.put("title", pr.title());
        out.put("url", pr.url());
        out.put("state", state);
        out.put("isDraft", state.equals("draft"));
        out.put("isMerged", state.equals("merged"));
        out.put("isClosed", state.equals("closed"));
        out.put("headSha", pr.headSha());
        out.put("updatedAt", pr.updatedAt());
        out.put("mergeable", pr.mergeable());
        out.put("mergeableState", pr.mergeableState() == null ? "unknown" : pr.mergeableState());
        out.put("mergeBlockedReason", req.get("mergeBlockedReason"));
        var c = new LinkedHashMap<String, Object>();
        for (String k : List.of("total", "passed", "failed", "pending", "skipped")) {
            c.put(k, checks.get(k));
        }
        c.put("failedNames",
                items.stream()
                     .filter(i -> "failed".equals(i.get("status")))
                     .map(i -> i.get("name"))
                     .toList());
        c.put("skippedNames",
                items.stream()
                     .filter(i -> "skipped".equals(i.get("status")))
                     .map(i -> i.get("name"))
                     .toList());
        out.put("checks", c);
        var r = new LinkedHashMap<String, Object>();
        r.put("decision", approvals.get("decision"));
        r.put("approvals", approvals.get("have"));
        r.put("changesRequested", approvals.get("changesRequested"));
        out.put("reviews", r);
        var cm = new LinkedHashMap<String, Object>();
        cm.put("conversationCount", conversations);
        cm.put("reviewCommentCount", read.reviewCommentCount());
        cm.put("totalCount", conversations + read.reviewCommentCount());
        Object unresolved = ((Map<?, ?>) req.get("threads")).get("unresolved");
        if (unresolved != null) {
            cm.put("unresolvedThreadCount", unresolved);
        }
        out.put("comments", cm);
        out.put("requirements", req);
        // Presence-detected: the PR head branch in a workspace checkout of this repository holds commits the PR
        // head lacks (a fix committed but not pushed; localDiverged after a local rebase). Local refs only.
        if ((state.equals("open") || state.equals("draft")) && pr.headSha() != null) {
            try {
                var roots = store.tx(db -> store.listGitRoots(db, workspaceId));
                var lead = PrLocalLead.lead(w, roots, new RepoRef(owner, repo), pr.sourceBranch(),
                        pr.headSha());
                if (lead != null) {
                    out.put("localAhead", lead.ahead());
                    if (lead.diverged()) {
                        out.put("localDiverged", true);
                    }
                }
            } catch (RuntimeException e) {
                // unknown reads as absent
            }
        }
        // Presence-detected: other open PRs into the same base that edit this PR's files; absent when the
        // listing is unknown.
        if (state.equals("open") || state.equals("draft")) {
            Listing listing;
            try {
                listing = listingRead.get(20, TimeUnit.SECONDS);
            } catch (Exception e) {
                listing = null;
            }
            var overlaps = listing == null ? null : PrOverlap.compute(listing, prNumber, pr.targetBranch());
            if (overlaps != null) {
                out.put("overlappingPrs", overlaps.wire());
            }
        }
        // Presence-detected: while the global forge rate-limit pause holds, the PR monitors' checklists are not
        // being refreshed. Sampled after the reads; this one-shot read itself is not gated.
        String paused = ForgeRateLimit.GATE.pausedUntil();
        if (paused != null) {
            out.put("pausedUntil", paused);
        }
        return out;
    }
}
