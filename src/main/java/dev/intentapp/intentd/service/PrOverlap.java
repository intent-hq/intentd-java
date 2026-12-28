package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * Other open PRs into the same base that edit files this PR edits (intentd
 * pr_overlap.rs, 91c77f0fa; PROTOCOL §5.7 {@code overlappingPrs}). Two
 * sibling PRs edited the same files unnoticed until the merge queue ejected
 * one (cloudlands-fe#5331 behind #5332); the report makes that visible while a
 * rebase is still cheap. Forge data only: one bounded GraphQL listing per
 * repository (100 most recently updated open PRs, 100 files each, one quota
 * point), reused for 5 minutes ({@code open_pr_files_cache}; a failed read
 * for one minute). Every failure leaves the overlap unknown.
 */
final class PrOverlap {
    private static final Logger LOG = Logger.getLogger(PrOverlap.class.getName());

    private PrOverlap() {}

    /** Overlapping PRs returned, most shared files first. */
    static final int MAX_PRS = 10;

    /** Shared files listed per overlapping PR. */
    static final int MAX_FILES = 10;

    /** Characters kept of an overlapping PR's title. */
    static final int MAX_TITLE_CHARS = 200;

    /** Overlapping open PRs named in a checklist row or as wake lines. */
    static final int OVERLAPS_SHOWN = 3;

    static final long MAX_AGE_NANOS = 300L * 1_000_000_000L;
    static final long FAILURE_MAX_AGE_NANOS = 60L * 1_000_000_000L;
    private static final int MAX_ENTRIES = 64;

    private static final String MERGE_QUEUE_SELECTION = " isInMergeQueue mergeQueueEntry { position }";

    static final String QUERY =
            """
            query ListOpenPrFiles($owner: String!, $repo: String!) {
              repository(owner: $owner, name: $repo) {
                pullRequests(states:OPEN,first:100,orderBy:{field:UPDATED_AT,direction:DESC}) {
                  totalCount
                  nodes { number title url baseRefName changedFiles isInMergeQueue mergeQueueEntry { position } files(first:100) { nodes { path } } }
                }
              }
            }""";

    /** {@code OpenPrFiles}. */
    record OpenPr(
            long number,
            String title,
            String url,
            String base,
            List<String> files,
            boolean filesComplete,
            Boolean isInMergeQueue,
            Long mergeQueuePosition) {}

    /** Observed merge-queue state of a listed open PR. */
    record QueueState(Boolean isInMergeQueue, Long mergeQueuePosition) {
        static QueueState of(Boolean isInMergeQueue, Long mergeQueuePosition) {
            Long pos = Boolean.TRUE.equals(isInMergeQueue) && mergeQueuePosition != null && mergeQueuePosition > 0
                    ? mergeQueuePosition
                    : null;
            return new QueueState(isInMergeQueue, pos);
        }
    }

    /** {@code OpenPrFilesListing}: most recently updated first. */
    record Listing(List<OpenPr> prs, boolean complete) {}

    /**
     * {@code OverlapMark}: enough to tell a newly overlapping PR apart and
     * render its merge-queue status.
     */
    record Mark(long number, long sharedFiles, Boolean isInMergeQueue,
                Long mergeQueuePosition) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("number", number);
            m.put("sharedFiles", sharedFiles);
            if (isInMergeQueue != null) {
                m.put("isInMergeQueue", isInMergeQueue);
            }
            if (mergeQueuePosition != null) {
                m.put("mergeQueuePosition", mergeQueuePosition);
            }
            return m;
        }
    }

    /** {@code Overlaps}. */
    record Overlaps(
            List<Map<String, Object>> prs,
            long total,
            boolean complete,
            List<Mark> marks,
            Map<Long, QueueState> listed,
            Set<Long> settled,
            boolean listingComplete,
            boolean ownComplete) {
        /** The {@code overlappingPrs} snapshot field. */
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("prs", prs);
            m.put("total", total);
            m.put("complete", complete);
            return m;
        }
    }

    private record Entry(long started, Listing listing) {}

    private static final Map<String, Entry> CACHE = new ConcurrentHashMap<>();
    private static final Map<String, Object> LOCKS = new ConcurrentHashMap<>();

    static String cutTitle(String title) {
        int[] cps = title.codePoints().toArray();
        if (cps.length <= MAX_TITLE_CHARS) {
            return title;
        }
        return new String(cps, 0, MAX_TITLE_CHARS - 1) + "…";
    }

    /** {@code parse_open_pr_files}: the {@code pullRequests} connection. */
    static Listing parse(Object connection) {
        if (!(connection instanceof Map<?, ?> c) || !(c.get("nodes") instanceof List<?> nodes) || !(c.get("totalCount") instanceof Number total)) {
            throw new IllegalArgumentException("open PR listing: missing nodes or totalCount");
        }
        var prs = new ArrayList<OpenPr>();
        for (Object n : nodes) {
            if (!(n instanceof Map<?, ?> node) || !(node.get("number") instanceof Number number)) {
                throw new IllegalArgumentException("open PR listing: PR without a number");
            }
            if (!(node.get("baseRefName") instanceof String base)) {
                throw new IllegalArgumentException("open PR listing: PR without a base");
            }
            var files = new ArrayList<String>();
            if (GitHub.at(node, "files", "nodes") instanceof List<?> fl) {
                for (Object f : fl) {
                    if (f instanceof Map<?, ?> fm && fm.get("path") instanceof String path) {
                        files.add(path);
                    }
                }
            }
            boolean filesComplete = node.get("changedFiles") instanceof Number changed && changed.longValue() <= files.size();
            Boolean isInMergeQueue = node.get("isInMergeQueue") instanceof Boolean b ? b : null;
            Long mergeQueuePosition = Boolean.TRUE.equals(isInMergeQueue)
                            && GitHub.at(node, "mergeQueueEntry", "position") instanceof Number p
                            && p.longValue() > 0
                            && p.longValue() <= 0xffffffffL
                    ? p.longValue()
                    : null;
            prs.add(
                    new OpenPr(
                            number.longValue(),
                            node.get("title") instanceof String t ? t : "",
                            node.get("url") instanceof String u ? u : "",
                            base,
                            files,
                            filesComplete,
                            isInMergeQueue,
                            mergeQueuePosition));
        }
        return new Listing(prs, total.longValue() <= prs.size());
    }

    private static Object graphqlOpenPrFiles(GitHub gh, Map<String, Object> vars) {
        try {
            return gh.graphql(QUERY, vars);
        } catch (RuntimeException ex) {
            String msg = ex.getMessage() == null ? "" : ex.getMessage().toLowerCase(Locale.ROOT);
            if (!msg.contains("mergequeue") && !msg.contains("merge_queue")) {
                throw ex;
            }
            return gh.graphql(QUERY.replace(MERGE_QUEUE_SELECTION, ""), vars);
        }
    }

    /**
     * The repository's open-PR files listing through the process-wide cache;
     * null when unknown (any failure, quota exhaustion included).
     */
    static Listing listing(GitHub gh, String owner, String repo) {
        String key = gh.cacheScope()
                + "|"
                + owner.toLowerCase(Locale.ROOT)
                + "/"
                + repo.toLowerCase(Locale.ROOT);
        Object lock = LOCKS.computeIfAbsent(key, k -> new Object());
        synchronized (lock) {
            long now = System.nanoTime();
            Entry e = CACHE.get(key);
            if (e != null && now - e.started() < (e.listing() == null ? FAILURE_MAX_AGE_NANOS : MAX_AGE_NANOS)) {
                return e.listing();
            }
            if (CACHE.size() >= MAX_ENTRIES) {
                CACHE.entrySet().removeIf(x -> now - x.getValue().started() >= MAX_AGE_NANOS);
                if (CACHE.size() >= MAX_ENTRIES) {
                    CACHE.entrySet()
                         .stream()
                         .min(
                                 (a, b) -> Long.compare(a.getValue().started(), b.getValue().started()))
                         .ifPresent(x -> CACHE.remove(x.getKey()));
                }
            }
            Listing listing;
            try {
                var vars = new LinkedHashMap<String, Object>();
                vars.put("owner", owner);
                vars.put("repo", repo);
                Object connection = GitHub.at(graphqlOpenPrFiles(gh, vars), "repository", "pullRequests");
                listing = connection == null ? null : parse(connection);
            } catch (RuntimeException ex) {
                LOG.warning("open PR files unreadable; overlaps unknown: "
                        + owner
                        + "/"
                        + repo
                        + ": "
                        + ex.getMessage());
                listing = null;
            }
            CACHE.put(key, new Entry(now, listing));
            return listing;
        }
    }

    /**
     * {@code compute}: the open PRs into {@code base} other than {@code
     * number} that share a file with it; null when {@code number} is not in
     * the listing (its own files are then unknown).
     */
    static Overlaps compute(Listing listing, long number, String base) {
        OpenPr own = null;
        for (var pr : listing.prs()) {
            if (pr.number() == number) {
                own = pr;
                break;
            }
        }
        if (own == null) {
            return null;
        }
        var ownFiles = new TreeSet<>(own.files());
        boolean complete = listing.complete() && own.filesComplete();
        record Found(List<String> shared, OpenPr pr) {}
        var found = new ArrayList<Found>();
        for (var pr : listing.prs()) {
            if (pr.number() == number || !pr.base().equals(base)) {
                continue;
            }
            complete &= pr.filesComplete();
            var shared = new TreeSet<String>();
            for (String f : pr.files()) {
                if (ownFiles.contains(f)) {
                    shared.add(f);
                }
            }
            if (!shared.isEmpty()) {
                found.add(new Found(new ArrayList<>(shared), pr));
            }
        }
        found.sort((a, b) -> a.shared().size() != b.shared().size() ? Integer.compare(b.shared().size(),
                a.shared().size())
                : Long.compare(a.pr().number(),
                b.pr().number()));
        var marks = new ArrayList<Mark>();
        var prs = new ArrayList<Map<String, Object>>();
        for (var f : found) {
            QueueState qs = QueueState.of(f.pr().isInMergeQueue(),
                    f.pr().mergeQueuePosition());
            marks.add(
                    new Mark(
                            f.pr().number(),
                            f.shared().size(),
                            qs.isInMergeQueue(),
                            qs.mergeQueuePosition()));
            if (prs.size() < MAX_PRS) {
                var m = new LinkedHashMap<String, Object>();
                m.put("number", f.pr().number());
                m.put("title", cutTitle(f.pr().title()));
                m.put("url", f.pr().url());
                m.put("sharedFileCount", (long) f.shared().size());
                m.put("files",
                        new ArrayList<>(f.shared().subList(0, Math.min(MAX_FILES, f.shared().size()))));
                if (qs.isInMergeQueue() != null) {
                    m.put("isInMergeQueue", qs.isInMergeQueue());
                }
                if (qs.mergeQueuePosition() != null) {
                    m.put("mergeQueuePosition", qs.mergeQueuePosition());
                }
                prs.add(m);
            }
        }
        var listed = new TreeMap<Long, QueueState>();
        var settled = new TreeSet<Long>();
        for (var pr : listing.prs()) {
            listed.put(pr.number(),
                    QueueState.of(pr.isInMergeQueue(), pr.mergeQueuePosition()));
            if (pr.filesComplete()) {
                settled.add(pr.number());
            }
        }
        return new Overlaps(prs, found.size(), complete, marks, listed,
                settled, listing.complete(), own.filesComplete());
    }

    /**
     * {@code carry}: the monitor's overlap set after this read — its
     * overlaps, plus every previous one the read cannot rule out (a PR past
     * the listing page or with a cut file list), so an overlap that drops off
     * the page and comes back is not reported as new.
     */
    static List<Mark> carry(List<Mark> previous, Overlaps overlaps) {
        var marks = new ArrayList<>(overlaps.marks());
        for (var mark : previous == null ? List.<Mark>of() : previous) {
            QueueState listedQueue = overlaps.listed().get(mark.number());
            boolean unknown = listedQueue != null
                    ? !overlaps.ownComplete() || !overlaps.settled().contains(mark.number())
                    : !overlaps.listingComplete();
            if (unknown && marks.stream().noneMatch(m -> m.number() == mark.number())) {
                QueueState refreshed = listedQueue != null ? listedQueue : new QueueState(null, null);
                marks.add(new Mark(mark.number(), mark.sharedFiles(), refreshed.isInMergeQueue(),
                        refreshed.mergeQueuePosition()));
            }
        }
        marks.sort((a, b) -> a.sharedFiles() != b.sharedFiles() ? Long.compare(b.sharedFiles(), a.sharedFiles()) : Long.compare(a.number(), b.number()));
        return marks;
    }

    static List<Mark> marksOf(Object wire) {
        if (!(wire instanceof List<?> l)) {
            return null;
        }
        var out = new ArrayList<Mark>();
        for (Object o : l) {
            if (o instanceof Map<?, ?> m && m.get("number") instanceof Number n) {
                Boolean inQueue = m.get("isInMergeQueue") instanceof Boolean b ? b : null;
                Long pos = m.get("mergeQueuePosition") instanceof Number p ? p.longValue() : null;
                QueueState qs = QueueState.of(inQueue, pos);
                out.add(
                        new Mark(
                                n.longValue(),
                                m.get("sharedFiles") instanceof Number s ? s.longValue() : 0,
                                qs.isInMergeQueue(),
                                qs.mergeQueuePosition()));
            }
        }
        return out;
    }

    static List<Object> wireMarks(List<Mark> marks) {
        var out = new ArrayList<Object>();
        for (var m : marks) {
            out.add(m.wire());
        }
        return out;
    }
}
