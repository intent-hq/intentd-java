package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.FileSearch.ContentResult;
import dev.intentapp.intentd.service.FileSearch.Opts;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.EventQuery;
import dev.intentapp.intentd.store.Store.EventRow;
import dev.intentapp.intentd.store.Store.NoteFtsCursor;
import dev.intentapp.intentd.store.Store.NoteFtsMatch;
import dev.intentapp.intentd.store.Store.NoteFtsOptions;

/**
 * {@code search.notes}, {@code search.events} and {@code search.cancel}
 * (protocol §5.15), ported from intentd's {@code search_notes}, {@code
 * search_events}, {@code search_ops} and {@code intent_search} adapters. Notes
 * are searched through the {@code note_fts} index (bm25 with title 5, content
 * 1, tags 2; the preferred workspace boosted, archived workspaces penalized),
 * paged by a keyset {@code nextToken} that re-anchors on its last hits. Unlike
 * intentd, the streamed {@code search:result} / {@code search:done} events are
 * not stored in the event log (intentd stores them and never ages them out).
 * {@code search.messages} uses the agent message FTS index;
 * {@code search.fileNames} / {@code search.inFiles} / {@code search.codebase}
 * walk the worktree like the {@code ignore} crate ({@link FileSearch});
 * {@code search.codebase} has no context engine and always takes the content
 * search fallback.
 */
public final class SearchService {
    static final int MATCH_LIMIT_DEFAULT = 50;
    static final int MATCH_LIMIT_MAX = 200;
    static final int INLINE_THRESHOLD = 25;
    static final int STREAM_BATCH_SIZE = 10;
    static final long BUDGET = 480_000;
    private static final int NOTE_PAGE_ANCHORS = 8;
    private static final int PREVIEW_MAX = 160;

    private final Store store;
    private final EventBus events;
    private final WorkspaceService workspaces;
    private final Map<String, AtomicBoolean> running = new ConcurrentHashMap<>();

    public SearchService(Store store, EventBus events, WorkspaceService workspaces) {
        this.store = store;
        this.events = events;
        this.workspaces = workspaces;
    }

    public void register(Router router) {
        router.register("search.notes", (p, c) -> searchNotes(p));
        router.register("search.events", (p, c) -> searchEvents(p));
        router.register("search.messages", (p, c) -> searchMessages(p));
        router.register("search.fileNames", (p, c) -> searchFileNames(p));
        router.register("search.inFiles", (p, c) -> searchInFiles(p));
        router.register("search.codebase", (p, c) -> searchCodebase(p));
        router.register("search.cancel",
                (p, c) -> {
                    if (!(p.raw().get("requestId") instanceof String id)) {
                        throw RpcException.invalidParams("Missing required parameter: requestId");
                    }
                    AtomicBoolean flag = running.get(id);
                    if (flag != null) {
                        flag.set(true);
                    }
                    return Map.of("ok", true);
                });
    }

    // ---- text helpers (intent_search::adapters) ----------------------------------------------

    /** Rust's {@code char::is_alphanumeric}. */
    static boolean isAlphanumeric(int cp) {
        if (Character.isAlphabetic(cp)) {
            return true;
        }
        int t = Character.getType(cp);
        return t == Character.DECIMAL_DIGIT_NUMBER || t == Character.LETTER_NUMBER || t == Character.OTHER_NUMBER;
    }

    /** Rust's {@code split(|c| !c.is_alphanumeric())} without empty pieces. */
    static List<String> tokens(String raw) {
        var out = new ArrayList<String>();
        int i = 0;
        while (i < raw.length()) {
            int start = i;
            while (i < raw.length() && isAlphanumeric(raw.codePointAt(i))) {
                i += Character.charCount(raw.codePointAt(i));
            }
            if (i > start) {
                out.add(raw.substring(start, i));
            }
            if (i < raw.length()) {
                i += Character.charCount(raw.codePointAt(i));
            }
        }
        return out;
    }

    /**
     * {@code fts_match_expr}: quoted tokens joined by AND, the last one also
     * as a prefix; null without tokens.
     */
    static String ftsMatchExpr(String raw) {
        List<String> t = tokens(raw);
        if (t.isEmpty()) {
            return null;
        }
        var parts = new ArrayList<String>();
        for (int i = 0; i < t.size() - 1; i++) {
            parts.add("\"" + t.get(i) + "\"");
        }
        String last = t.getLast();
        parts.add("(\"" + last + "\" OR \"" + last + "\"*)");
        return String.join(" AND ", parts);
    }

    /**
     * Rust's {@code str::to_lowercase}: the full lowercase mapping per code
     * point ({@code İ} becomes {@code i̇}), and {@code Σ} becomes {@code ς}
     * only at the end of a word (a cased letter before it, none after it,
     * skipping case-ignorable characters). Java's {@code toLowerCase} decides
     * the final sigma differently.
     */
    static String lower(String s) {
        var out = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); ) {
            int cp = s.codePointAt(i);
            int next = i + Character.charCount(cp);
            if (cp == 'Σ') {
                out.append(casedBefore(s, i) && !casedAfter(s, next)
                        ? 'ς'
                        : 'σ');
            } else if (cp == 0x130) {
                out.append("i\u0307");
            } else {
                out.appendCodePoint(Character.toLowerCase(cp));
            }
            i = next;
        }
        return out.toString();
    }

    private static boolean isCased(int cp) {
        return Character.isLowerCase(cp) || Character.isUpperCase(cp) || Character.getType(cp) == Character.TITLECASE_LETTER;
    }

    private static boolean isCaseIgnorable(int cp) {
        return switch (Character.getType(cp)) {
            case Character.NON_SPACING_MARK, Character.ENCLOSING_MARK, Character.FORMAT, Character.MODIFIER_LETTER, Character.MODIFIER_SYMBOL -> true;
            default ->
                    cp == '\''
                            || cp == '.'
                            || cp == ':'
                            || cp == 0xB7
                            || cp == 0x387
                            || cp == 0x55F
                            || cp == 0x5F4
                            || cp == 0x2018
                            || cp == 0x2019
                            || cp == 0x2024
                            || cp == 0xFE13
                            || cp == 0xFE52
                            || cp == 0xFE55
                            || cp == 0xFF07
                            || cp == 0xFF0E
                            || cp == 0xFF1A;
        };
    }

    private static boolean casedBefore(String s, int i) {
        while (i > 0) {
            int cp = s.codePointBefore(i);
            if (!isCaseIgnorable(cp)) {
                return isCased(cp);
            }
            i -= Character.charCount(cp);
        }
        return false;
    }

    private static boolean casedAfter(String s, int i) {
        while (i < s.length()) {
            int cp = s.codePointAt(i);
            if (!isCaseIgnorable(cp)) {
                return isCased(cp);
            }
            i += Character.charCount(cp);
        }
        return false;
    }

    static boolean containsCi(String haystack, String query) {
        return !query.isEmpty() && lower(haystack).contains(lower(query));
    }

    /**
     * {@code make_preview}: one line around the first case-insensitive match,
     * 160 characters, with ellipses.
     */
    static String makePreview(String text, String query) {
        var flat = new StringBuilder();
        boolean prevSpace = false;
        for (int i = 0; i < text.length(); ) {
            int cp = text.codePointAt(i);
            i += Character.charCount(cp);
            if (SetContentRules.isUnicodeWhiteSpace(cp)) {
                cp = ' ';
            }
            if (cp == ' ') {
                if (!prevSpace) {
                    flat.append(' ');
                }
                prevSpace = true;
            } else {
                flat.appendCodePoint(cp);
                prevSpace = false;
            }
        }
        String collapsed = flat.toString();
        int[] chars = collapsed.codePoints().toArray();
        String low = lower(collapsed);
        int idx = low.indexOf(lower(query));
        int startChar = idx < 0 ? 0 : low.codePointCount(0, idx);
        int windowStart = Math.max(0, startChar - 20);
        int windowEnd = Math.min(windowStart + PREVIEW_MAX, chars.length);
        var out = new StringBuilder();
        if (windowStart > 0) {
            out.append('…');
        }
        for (int i = windowStart; i < windowEnd; i++) {
            out.appendCodePoint(chars[i]);
        }
        if (windowEnd < chars.length) {
            out.append('…');
        }
        return SetContentRules.trimUnicode(out.toString());
    }

    /** {@code fts_preview}: around the first query token found literally. */
    static String ftsPreview(String text, String rawQuery) {
        String term = tokens(rawQuery)
                .stream()
                .filter(t -> containsCi(text, t))
                .findFirst()
                .orElse("");
        return makePreview(text, term);
    }

    /** {@code match_limit}: absent → 50, negative → 0, at most 200. */
    static int matchLimit(Long limit) {
        return limit == null ? MATCH_LIMIT_DEFAULT : (int) Math.min(Math.max(limit, 0), MATCH_LIMIT_MAX);
    }

    // ---- search.notes ------------------------------------------------------------------------

    private static String optStrStrict(Params p, String name) {
        Object v = p.raw().get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams(name + " must be a string");
    }

    /**
     * {@code note_page_scope}: SHA-256 of the request fields that select the
     * results.
     */
    static String pageScope(String query, String workspaceId, String preferWorkspaceId,
                            boolean includeArchived) {
        var key = new ArrayList<Object>();
        key.add("search.notes");
        key.add(query);
        key.add(workspaceId);
        key.add(preferWorkspaceId);
        key.add(includeArchived);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(Json.write(key).getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Map<String, Object> cursorJson(NoteFtsCursor k) {
        var m = new LinkedHashMap<String, Object>();
        m.put("rank", k.rank());
        m.put("updatedAt", k.updatedAt());
        m.put("workspaceId", k.workspaceId());
        m.put("noteId", k.noteId());
        return m;
    }

    private static String encodeToken(String scope, List<NoteFtsCursor> anchors) {
        var m = new LinkedHashMap<String, Object>();
        m.put("version", 2L);
        m.put("method", "search.notes");
        m.put("scope", scope);
        m.put("anchors",
                anchors.stream()
                       .map(SearchService::cursorJson)
                       .toList());
        return Json.write(m);
    }

    /** {@code decode_note_page_token}. */
    static List<NoteFtsCursor> decodeToken(String token, String scope) {
        RpcException invalid = RpcException.invalidParams("search.notes: invalid or mismatched nextToken");
        Object parsed;
        try {
            parsed = Json.parse(token);
        } catch (ParseException e) {
            throw invalid;
        }
        if (!(parsed instanceof Map<?, ?> m)
                || !Long.valueOf(2).equals(m.get("version"))
                || !"search.notes".equals(m.get("method"))
                || !scope.equals(m.get("scope"))
                || !(m.get("anchors") instanceof List<?> anchors)
                || anchors.isEmpty()
                || anchors.size() > NOTE_PAGE_ANCHORS) {
            throw invalid;
        }
        var out = new ArrayList<NoteFtsCursor>();
        for (Object a : anchors) {
            if (!(a instanceof Map<?, ?> x)
                    || !(x.get("rank") instanceof Number rank)
                    || !(x.get("updatedAt") instanceof String u)
                    || !(x.get("workspaceId") instanceof String w)
                    || !(x.get("noteId") instanceof String n)) {
                throw invalid;
            }
            out.add(new NoteFtsCursor(rank.doubleValue(), u, w, n));
        }
        return out;
    }

    private Map<String, Object> searchNotes(Params p) {
        if (!(p.raw().get("query") instanceof String query)) {
            throw RpcException.invalidParams("Missing required parameter: query");
        }
        String workspaceId = optStrStrict(p, "workspaceId");
        String prefer = optStrStrict(p, "preferWorkspaceId");
        if (workspaceId != null && workspaceId.isEmpty()) {
            throw RpcException.invalidParams("workspaceId must not be empty");
        }
        if (prefer != null && prefer.isEmpty()) {
            throw RpcException.invalidParams("preferWorkspaceId must not be empty");
        }
        Long limitRaw = null;
        Object l = p.raw().get("limit");
        if (l != null) {
            if (!(l instanceof Long n) || n < 0) {
                throw RpcException.invalidParams("limit must be a nonnegative signed 64-bit integer");
            }
            limitRaw = n;
        }
        Object ia = p.raw().get("includeArchived");
        if (ia != null && !(ia instanceof Boolean)) {
            throw RpcException.invalidParams("includeArchived must be a boolean");
        }
        boolean includeArchived = ia == null || (Boolean) ia;
        String requestId = optStrStrict(p, "requestId");
        String token = optStrStrict(p, "nextToken");
        String scope = pageScope(query, workspaceId, prefer, includeArchived);
        List<NoteFtsCursor> anchors = token == null ? null : decodeToken(token, scope);
        int limit = matchLimit(limitRaw);
        if (workspaceId != null) {
            workspaces.require(workspaceId);
        }
        String expr = ftsMatchExpr(query);
        var base = new NoteFtsOptions(workspaceId, prefer, includeArchived,
                limit == 0 ? 0L : limit + 1L, null);
        List<NoteFtsMatch> hits = List.of();
        if (expr != null) {
            hits = store.tx(db -> {
                NoteFtsCursor after = null;
                if (anchors != null) {
                    List<NoteFtsCursor> current = store.noteFtsPositions(db, expr, base,
                            anchors.stream()
                                   .map(a -> new String[] {a.workspaceId(), a.noteId()})
                                   .toList());
                    for (int i = anchors.size() - 1;
                         i >= 0 && after == null;
                         i--) {
                        NoteFtsCursor a = anchors.get(i);
                        after = current.stream()
                                       .filter(c ->
                                               c.workspaceId().equals(a.workspaceId()) && c.noteId().equals(a.noteId()) && c.updatedAt().equals(a.updatedAt()))
                                       .findFirst()
                                       .orElse(null);
                    }
                    if (after == null) {
                        after = anchors.getLast();
                    }
                }
                return store.searchNotesFts(
                        db,
                        expr,
                        new NoteFtsOptions(base.workspaceId(), base.preferWorkspaceId(), base.includeArchived(),
                                base.limit(), after));
            });
        }
        var keys = hits.stream()
                       .map(
                               h -> new NoteFtsCursor(h.rank(), h.updatedAt(), h.workspaceId(), h.noteId()))
                       .toList();
        var matches = new ArrayList<Map<String, Object>>();
        for (NoteFtsMatch h : hits) {
            var m = new LinkedHashMap<String, Object>();
            m.put("noteId", h.noteId());
            m.put("preview", ftsPreview(h.title()
                    + " "
                    + h.content()
                    + " "
                    + String.join(" ", h.tags()),
                    query));
            m.put("score", -h.rank());
            m.put("workspaceId", h.workspaceId());
            m.put("title", h.title());
            m.put("updatedAt", h.updatedAt());
            m.put("isArchived", h.archived());
            m.put("workspaceArchived", h.workspaceArchived());
            matches.add(m);
        }
        return notePage(requestId != null ? requestId : "srch-" + UUID.randomUUID(), matches,
                keys, limit, scope);
    }

    /**
     * {@code fit_note_hit}: cut an oversized title to fit, with {@code
     * titleTruncated} and {@code titleBytes}.
     */
    private static void fitHit(Map<String, Object> row, long budget) {
        if (NoteReadBounds.jsonLen(row) <= budget || !(row.get("title") instanceof String title)) {
            return;
        }
        byte[] bytes = title.getBytes(StandardCharsets.UTF_8);
        row.put("titleTruncated", true);
        row.put("titleBytes", (long) bytes.length);
        int keep = bytes.length;
        while (true) {
            long over = Math.max(0, NoteReadBounds.jsonLen(row) - budget);
            if (over == 0 || keep == 0) {
                return;
            }
            keep = (int) Math.max(0, keep - over);
            while (keep > 0 && keep < bytes.length && (bytes[keep] & 0xC0) == 0x80) {
                keep--;
            }
            row.put("title", new String(bytes, 0, keep, StandardCharsets.UTF_8));
        }
    }

    /** {@code note_page_reply}. */
    private static Map<String, Object> notePage(String requestId, List<Map<String, Object>> hits, List<NoteFtsCursor> keys,
            int limit, String scope) {
        boolean moreRows = hits.size() > limit;
        var rows = new ArrayList<>(hits.subList(0, Math.min(limit, hits.size())));
        var widest = new ArrayList<>(keys.subList(0, Math.min(limit, keys.size())));
        widest.sort(Comparator.comparingInt((NoteFtsCursor k) -> Json.write(cursorJson(k)).length())
                .reversed());
        var envelope = new LinkedHashMap<String, Object>();
        envelope.put("requestId", requestId);
        envelope.put("matches", List.of());
        envelope.put("indexed", true);
        envelope.put("nextToken", encodeToken(scope, widest.subList(0, Math.min(NOTE_PAGE_ANCHORS, widest.size()))));
        long budget = Math.max(0, BUDGET - NoteReadBounds.jsonLen(envelope));
        for (var row : rows) {
            fitHit(row, Math.max(0, budget - 3));
        }
        int kept = rows.size();
        long total = 2;
        for (int i = 0; i < rows.size(); i++) {
            long size = NoteReadBounds.jsonLen(rows.get(i)) + 1;
            if (i > 0 && total + size > budget) {
                kept = i;
                break;
            }
            total += size;
        }
        boolean cut = kept < rows.size();
        var result = new LinkedHashMap<String, Object>();
        result.put("requestId", requestId);
        result.put("matches", new ArrayList<>(rows.subList(0, kept)));
        result.put("indexed", true);
        result.put("nextToken",
                kept > 0 && (cut || moreRows)
                        ? encodeToken(scope, keys.subList(Math.max(0, kept - NOTE_PAGE_ANCHORS), kept))
                        : null);
        return result;
    }

    // ---- search.events -----------------------------------------------------------------------

    private Map<String, Object> searchEvents(Params p) {
        if (!(p.raw().get("query") instanceof String query)) {
            throw RpcException.invalidParams("Missing required parameter: query");
        }
        String workspaceId = p.raw().get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        Object l = p.raw().get("limit");
        Long limitRaw = l instanceof Long n
                ? n
                : l instanceof Double d ? (Long) (long) (double) d : null;
        String requestId = p.raw().get("requestId") instanceof String r ? r : "srch-" + UUID.randomUUID();
        int limit = matchLimit(limitRaw);
        var flag = new AtomicBoolean();
        running.put(requestId, flag);
        List<EventRow> rows = store.tx(
                db -> store.queryEvents(
                        db,
                        new EventQuery(workspaceId, null, null, null, null, null,
                                null, null, null)));
        var matches = new ArrayList<Object>();
        if (limit > 0) {
            for (EventRow e : rows) {
                String text = e.type() + " " + Json.write(e.data());
                if (!containsCi(text, query)) {
                    continue;
                }
                var m = new LinkedHashMap<String, Object>();
                m.put("eventId", e.id());
                m.put("preview", makePreview(text, query));
                matches.add(m);
                if (matches.size() >= limit) {
                    break;
                }
            }
        }
        return deliver(requestId, workspaceId, matches, flag);
    }

    // ---- file search (intent-search) -----------------------------------------------------------

    static final long IN_FILES_MAX_RESULTS_DEFAULT = 500;
    static final long IN_FILES_MAX_RESULTS_MAX = 2000;
    static final long INLINE_MATCHES_BUDGET_BYTES = 480_000;

    private static String requireWs(Params p) {
        if (p.raw().get("workspaceId") instanceof String w && !w.isEmpty()) {
            return w;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    private static String requireStrP(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /** {@code search_root}: the workspace's worktree path, or null. */
    private Path searchRoot(String ws) {
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("not found: workspace " + ws));
        return GitService.worktreePath(w);
    }

    private static String requestIdOf(Params p) {
        return p.raw().get("requestId") instanceof String r ? r : "srch-" + UUID.randomUUID();
    }

    private Map<String, Object> searchFileNames(Params p) {
        String ws = requireWs(p);
        String pattern = requireStrP(p, "pattern");
        Integer limit = p.raw().get("limit") instanceof Long n && n >= 0
                ? (int) Math.min(n, Integer.MAX_VALUE)
                : null;
        String requestId = requestIdOf(p);
        var root = searchRoot(ws);
        var out = new LinkedHashMap<String, Object>();
        out.put("requestId", requestId);
        if (root == null) {
            out.put("files", List.of());
            out.put("truncated", false);
            return out;
        }
        var flag = new AtomicBoolean();
        running.put(requestId, flag);
        try {
            var r = FileSearch.fileNames(root, pattern, limit, flag);
            out.put("files", r.files());
            out.put("truncated", r.truncated());
            return out;
        } finally {
            running.remove(requestId);
        }
    }

    private Map<String, Object> searchInFiles(Params p) {
        String ws = requireWs(p);
        String query = requireStrP(p, "query");
        var parsed = FileSearch.parseOpts(p.raw().get("opts"));
        long max = Math.min(parsed.maxResults() == null ? IN_FILES_MAX_RESULTS_DEFAULT : parsed.maxResults(), IN_FILES_MAX_RESULTS_MAX);
        var opts = new Opts(parsed.caseSensitive(), parsed.regex(), parsed.globs(),
                max, INLINE_MATCHES_BUDGET_BYTES);
        String requestId = requestIdOf(p);
        var root = searchRoot(ws);
        var out = new LinkedHashMap<String, Object>();
        out.put("requestId", requestId);
        if (root == null) {
            out.put("matches", List.of());
            out.put("truncated", false);
            return out;
        }
        var flag = new AtomicBoolean();
        running.put(requestId, flag);
        try {
            var r = FileSearch.inFiles(root, query, opts, flag);
            out.put("matches", r.matches());
            out.put("truncated", r.truncated());
            return out;
        } finally {
            running.remove(requestId);
        }
    }

    /**
     * {@code search_codebase} without a context engine: content hits with a
     * symbol heuristic.
     */
    private Map<String, Object> searchCodebase(Params p) {
        String ws = requireWs(p);
        String query = requireStrP(p, "query");
        String requestId = requestIdOf(p);
        var root = searchRoot(ws);
        if (root == null) {
            var out = new LinkedHashMap<String, Object>();
            out.put("requestId", requestId);
            out.put("matches", List.of());
            return out;
        }
        var flag = new AtomicBoolean();
        running.put(requestId, flag);
        ContentResult r;
        try {
            r = FileSearch.inFiles(root, query, new Opts(false, false, List.of(), null, null), flag);
        } catch (RpcException e) {
            running.remove(requestId);
            throw e;
        }
        var matches = new ArrayList<Object>();
        for (var m : r.matches()) {
            String symbol = FileSearch.extractSymbol((String) m.get("preview"));
            var cm = new LinkedHashMap<String, Object>();
            cm.put("file", m.get("file"));
            if (symbol != null) {
                cm.put("symbol", symbol);
            }
            cm.put("line", m.get("line"));
            cm.put("preview", m.get("preview"));
            cm.put("score", symbol != null ? 1.0 : 0.5);
            matches.add(cm);
        }
        return deliver(requestId, ws, matches, flag);
    }

    /**
     * intent-store's {@code PREFER_WORKSPACE_BOOST} / {@code
     * ARCHIVED_WORKSPACE_PENALTY} (SQLite).
     */
    static final double PREFER_WORKSPACE_BOOST = 1.0;

    static final double ARCHIVED_WORKSPACE_PENALTY = 1.0;

    /** {@code search_messages_fts_sql}. */
    static String searchMessagesFtsSql(boolean workspace, boolean agent, boolean role) {
        String filters = (workspace ? " AND c.workspace_id = ?" : "")
                + (agent ? " AND c.agent_id = ?" : "")
                + (role ? " AND c.role = ?" : "");
        return "SELECT m.id AS message_id, m.agent_id, m.role, m.content, m.metadata, m.created_at, "
                + "s.workspace_id, s.name AS agent_name, top.adjusted_rank "
                + "FROM ( "
                + "SELECT agent_message_fts.rowid AS msg_rowid, "
                + "bm25(agent_message_fts) "
                + "- (CASE WHEN c.workspace_id = ? THEN ? ELSE 0.0 END) "
                + "+ (CASE WHEN w.archived <> 0 THEN ? ELSE 0.0 END) AS adjusted_rank "
                + "FROM agent_message_fts "
                + "JOIN agent_message_search_ctx c ON c.message_rowid = agent_message_fts.rowid "
                + "JOIN workspace w ON w.id = c.workspace_id "
                + "WHERE agent_message_fts MATCH ?"
                + filters
                + " "
                + "ORDER BY adjusted_rank ASC, msg_rowid DESC "
                + "LIMIT ? "
                + ") top "
                + "JOIN agent_message m ON m.rowid = top.msg_rowid "
                + "JOIN agent_session s ON s.id = m.agent_id "
                + "ORDER BY top.adjusted_rank ASC, m.created_at DESC, m.id ASC";
    }

    /** {@code message_text}: a message's text blocks joined by spaces. */
    static String messageText(Object content) {
        if (content instanceof String str) {
            return str;
        }
        if (content instanceof List<?> blocks) {
            var parts = new ArrayList<String>();
            for (Object b : blocks) {
                if (b instanceof Map<?, ?> m && m.get("text") instanceof String t) {
                    parts.add(t);
                }
            }
            return String.join(" ", parts);
        }
        return Json.write(content);
    }

    /**
     * {@code search_messages}: ranked full-text hits over user and assistant
     * messages (preferred workspace boosted, archived workspaces penalized).
     */
    private Map<String, Object> searchMessages(Params p) {
        Map<String, Object> raw = p.raw();
        String workspaceId = raw.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        if (!(raw.get("query") instanceof String query)) {
            throw RpcException.invalidParams("Missing required parameter: query");
        }
        String agentId = raw.get("agentId") instanceof String a ? a : null;
        String role = raw.get("role") instanceof String r ? r : null;
        Long limitRaw = raw.get("limit") instanceof Long n ? n : null;
        String prefer = raw.get("preferWorkspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        String requestId = raw.get("requestId") instanceof String r ? r : "srch-" + UUID.randomUUID();
        long limit = matchLimit(limitRaw);
        var flag = new AtomicBoolean();
        running.put(requestId, flag);
        String expr = ftsMatchExpr(query);
        var matches = new ArrayList<Object>();
        if (expr != null) {
            var args = new ArrayList<Object>();
            args.add(prefer);
            args.add(PREFER_WORKSPACE_BOOST);
            args.add(ARCHIVED_WORKSPACE_PENALTY);
            args.add(expr);
            if (workspaceId != null) {
                args.add(workspaceId);
            }
            if (agentId != null) {
                args.add(agentId);
            }
            if (role != null) {
                args.add(role);
            }
            args.add(limit);
            String sql = searchMessagesFtsSql(workspaceId != null, agentId != null, role != null);
            var rows = store.tx(db -> store.rows(db, sql, args.toArray()));
            for (var r : rows) {
                Object content;
                try {
                    content = Json.parse((String) r.get("content"));
                } catch (RuntimeException e) {
                    throw RpcException.internal("decode message content failed: " + e.getMessage());
                }
                var m = new LinkedHashMap<String, Object>();
                m.put("agentId", r.get("agent_id"));
                m.put("messageId", r.get("message_id"));
                m.put("preview", ftsPreview(messageText(content), query));
                double rank = r.get("adjusted_rank") instanceof Number n ? n.doubleValue() : 0.0;
                m.put("score", -rank);
                m.put("workspaceId", r.get("workspace_id"));
                m.put("agentName", r.get("agent_name"));
                m.put("role", r.get("role"));
                m.put("timestamp", r.get("created_at"));
                matches.add(m);
            }
        }
        return deliver(requestId, workspaceId, matches, flag);
    }

    /**
     * {@code deliver_search}: inline up to 25 matches (cut at the byte
     * budget with {@code truncated}); more, with a workspace, stream as {@code
     * search:result} batches of 10 and a final {@code search:done}.
     */
    private Map<String, Object> deliver(String requestId, String workspaceId, List<Object> matches,
            AtomicBoolean cancelled) {
        var result = new LinkedHashMap<String, Object>();
        result.put("requestId", requestId);
        if (workspaceId == null || matches.size() <= INLINE_THRESHOLD) {
            running.remove(requestId);
            long used = 0;
            int keep = matches.size();
            for (int i = 0; i < matches.size(); i++) {
                Object m = matches.get(i);
                used += (m instanceof String s ? s.getBytes(StandardCharsets.UTF_8).length : NoteReadBounds.jsonLen(m)) + 1;
                if (used > BUDGET) {
                    keep = i;
                    break;
                }
            }
            result.put("matches", new ArrayList<>(matches.subList(0, keep)));
            if (keep < matches.size()) {
                result.put("truncated", true);
            }
            return result;
        }
        result.put("matches", List.of());
        Router.afterReply(
                () -> Thread.ofVirtual().start(
                        () -> {
                            int emitted = 0;
                            boolean stopped = false;
                            for (int i = 0; i < matches.size(); i += STREAM_BATCH_SIZE) {
                                if (cancelled.get()) {
                                    stopped = true;
                                    break;
                                }
                                var batch = new ArrayList<>(matches.subList(i,
                                        Math.min(i + STREAM_BATCH_SIZE, matches.size())));
                                var data = new LinkedHashMap<String, Object>();
                                data.put("requestId", requestId);
                                data.put("matches", batch);
                                events.publishTransient("search:result", workspaceId, data);
                                emitted += batch.size();
                                try {
                                    Thread.sleep(20);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    stopped = true;
                                    break;
                                }
                            }
                            var done = new LinkedHashMap<String, Object>();
                            done.put("requestId", requestId);
                            done.put("total", (long) emitted);
                            done.put("truncated", stopped);
                            events.publishTransient("search:done", workspaceId, done);
                            running.remove(requestId);
                        }));
        return result;
    }
}
