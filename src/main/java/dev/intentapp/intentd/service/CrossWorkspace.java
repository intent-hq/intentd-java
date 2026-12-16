package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteFtsOptions;

/**
 * intentd's cross-workspace reads ({@code crossWorkspace.listSiblings} /
 * {@code listNotes} / {@code readNote}): same-repository siblings, or a
 * direct lineage relative or lineage sibling in any repository. The
 * {@code ws.crossWorkspace} bindings add links on top.
 */
public final class CrossWorkspace {
    static final int NOTE_READ_BUDGET_BYTES = 480_000;

    private final Store store;
    private final boolean allowAllWorkspaces;

    public CrossWorkspace(Store store) {
        this(store, false);
    }

    public CrossWorkspace(Store store, boolean allowAllWorkspaces) {
        this.store = store;
        this.allowAllWorkspaces = allowAllWorkspaces;
    }

    public void register(Router router) {
        router.register(
                "crossWorkspace.listSiblings",
                (p, c) -> {
                    String ws = requireWs(p);
                    Object raw = p.raw().get("includeRetired");
                    if (p.raw().containsKey("includeRetired") && !(raw instanceof Boolean)) {
                        throw RpcException.invalidParams("includeRetired must be a boolean");
                    }
                    return listSiblings(ws, Boolean.TRUE.equals(raw));
                });
        router.register("crossWorkspace.listNotes",
                (p, c) -> listNotes(requireWs(p), p.requireString("targetWorkspaceId")));
        router.register(
                "crossWorkspace.readNote",
                (p, c) -> {
                    String ws = requireWs(p);
                    String target = p.requireString("targetWorkspaceId");
                    String noteId = p.requireString("noteId");
                    return readNote(ws, target, noteId, positive(p, "startLine"),
                            positive(p, "maxLines"), positive(p, "startOffset"));
                });
    }

    private static String requireWs(Params p) {
        if (p.raw().get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    /** The router's {@code opt_positive_usize}. */
    private static Long positive(Params p, String name) {
        Object v = p.raw().get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof Long n && n >= 1) {
            return n;
        }
        throw RpcException.invalidParams(name + " must be a positive integer");
    }

    Map<String, Object> wsRow(String id) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM workspace WHERE id = ?", id));
        return rows.isEmpty() ? null : rows.getFirst();
    }

    /**
     * {@code github_repository_identity}: case-folded (owner, name), {@code
     * .git} stripped.
     */
    static String[] githubIdentity(Map<String, Object> w) {
        String owner = w.get("repository_owner") instanceof String o ? SkillService.rustTrim(o.toLowerCase(Locale.ROOT)) : "";
        String name = w.get("repository_name") instanceof String n ? SkillService.rustTrim(n.toLowerCase(Locale.ROOT)) : "";
        if (name.endsWith(".git")) {
            name = name.substring(0, name.length() - 4);
        }
        return owner.isEmpty() || name.isEmpty()
                ? null
                : new String[] {owner, name};
    }

    static String repoPath(Map<String, Object> w) {
        return w.get("repository_path") instanceof String p && !p.isEmpty()
                ? p
                : null;
    }

    static boolean hasRepositoryIdentity(Map<String, Object> w) {
        return githubIdentity(w) != null || repoPath(w) != null;
    }

    static boolean shareRepository(Map<String, Object> a, Map<String, Object> b) {
        String[] ia = githubIdentity(a);
        String[] ib = githubIdentity(b);
        if (ia != null && ib != null && Arrays.equals(ia, ib)) {
            return true;
        }
        String pa = repoPath(a);
        return pa != null && pa.equals(repoPath(b));
    }

    static boolean areRelatives(Map<String, Object> a, Map<String, Object> b) {
        return !a.get("id").equals(b.get("id")) && (b.get("id").equals(a.get("parent_workspace_id")) || a.get("id").equals(b.get("parent_workspace_id")));
    }

    /** {@code visible_workspace}: a live, non-Assistant workspace row, else null. */
    Map<String, Object> visibleWorkspace(String id) {
        if (id == null || WorkspaceService.CHIEF_ID.equals(id)) {
            return null;
        }
        return wsRow(id);
    }

    boolean visibleSiblings(Map<String, Object> a, Map<String, Object> b) {
        Object pa = a.get("parent_workspace_id");
        return !a.get("id").equals(b.get("id"))
                && pa != null
                && pa.equals(b.get("parent_workspace_id"))
                && visibleWorkspace((String) pa) != null;
    }

    /** {@code sibling_workspace_or_throw}. */
    Map<String, Object> siblingOrThrow(String ws, String target) {
        var current = wsRow(ws);
        if (current == null) {
            throw RpcException.internal("Current workspace not found");
        }
        var t = wsRow(target);
        if (t == null) {
            throw RpcException.internal("Target workspace not found: " + target);
        }
        if (allowAllWorkspaces && !WorkspaceService.CHIEF_ID.equals(target) && !"Deleted".equals(t.get("status"))) {
            return t;
        }
        boolean same = hasRepositoryIdentity(current) && shareRepository(current, t);
        if (!same && (areRelatives(current, t) || visibleSiblings(current, t))) {
            return t;
        }
        if (!hasRepositoryIdentity(current)) {
            throw RpcException.internal("Current workspace is not associated with a repository");
        }
        if (!shareRepository(current, t)) {
            throw RpcException.internal("Access denied: Can only access workspaces in the same repository");
        }
        return t;
    }

    /**
     * {@code cross_workspace_list_siblings}: same-repository workspaces, oldest
     * first.
     */
    public List<Map<String, Object>> listSiblings(String ws, boolean includeRetired) {
        var current = wsRow(ws);
        if (current == null) {
            throw RpcException.internal("Current workspace not found");
        }
        if (!hasRepositoryIdentity(current)) {
            throw RpcException.internal("Current workspace is not associated with a repository");
        }
        String predicate = includeRetired ? "" : " AND status <> 'Retired'";
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM workspace WHERE id <> ? AND id <> ?" + predicate + " ORDER BY created_at, id",
                WorkspaceService.CHIEF_ID, ws));
        var out = new ArrayList<Map<String, Object>>();
        for (var w : rows) {
            if ("Deleted".equals(w.get("status")) || !shareRepository(current, w)) {
                continue;
            }
            var row = new LinkedHashMap<String, Object>();
            String title = w.get("title") instanceof String t && !t.isEmpty()
                    ? t
                    : "Untitled";
            row.put("id", w.get("id"));
            row.put("title", title);
            row.put("branch", w.get("branch"));
            row.put("status", w.get("status"));
            row.put("createdAt", w.get("created_at"));
            row.put("updatedAt", w.get("updated_at"));
            out.add(row);
        }
        return out;
    }

    /** {@code cross_workspace_list_notes}: the target's notes, oldest first. */
    public List<Map<String, Object>> listNotes(String ws, String target) {
        siblingOrThrow(ws, target);
        var rows = store.tx(db -> store.rows(db, "SELECT id, title, created_at, updated_at FROM note WHERE workspace_id = ? ORDER BY created_at", target));
        var out = new ArrayList<Map<String, Object>>();
        for (var n : rows) {
            var row = new LinkedHashMap<String, Object>();
            row.put("id", n.get("id"));
            row.put("title", n.get("title"));
            row.put("createdAt", n.get("created_at"));
            row.put("updatedAt", n.get("updated_at"));
            out.add(row);
        }
        return out;
    }

    static int escapedLen(String s) {
        return (int) NoteReadBounds.jsonLen(s) - 2;
    }

    /** {@code cross_workspace_read_note} with a line window, bounded by default. */
    public Map<String, Object> readNote(String ws, String target, String noteId,
            Long startLineOpt, Long maxLinesOpt, Long startOffsetOpt) {
        boolean requested = startLineOpt != null || maxLinesOpt != null || startOffsetOpt != null;
        var t = siblingOrThrow(ws, target);
        var rows = store.tx(db -> store.rows(db, "SELECT id, title, content FROM note WHERE workspace_id = ? AND id = ?",
                target, noteId));
        if (rows.isEmpty()) {
            throw RpcException.internal("Note not found: " + noteId + " in workspace " + target);
        }
        var note = rows.getFirst();
        String content = note.get("content") instanceof String c ? c : "";
        String[] lines = content.split("\n", -1);
        int total = lines.length;
        long startLine = startLineOpt == null ? 1 : startLineOpt;
        if (startLine > total) {
            throw RpcException.invalidParams("invalid params: startLine (" + startLine + ") exceeds total lines in note (" + total + ")");
        }
        long startOffset = startOffsetOpt == null ? 0 : startOffsetOpt;
        byte[] first = lines[(int) startLine - 1].getBytes(StandardCharsets.UTF_8);
        if (startOffset > 0 && (startOffset >= first.length || (first[(int) startOffset] & 0xC0) == 0x80)) {
            throw RpcException.invalidParams("invalid params: startOffset (" + startOffset + ") is not a character boundary inside the start line (" + first.length + " bytes)");
        }
        long maxLines = maxLinesOpt == null ? Long.MAX_VALUE : Math.max(1, maxLinesOpt);
        var body = new StringBuilder();
        var numbered = new StringBuilder();
        long endLine = startLine - 1;
        boolean lineCut = false;
        Long cutOffset = null;
        long used = 0;
        for (long number = startLine; number <= total; number++) {
            if (number - startLine >= maxLines) {
                break;
            }
            long lineOffset = number == startLine ? startOffset : 0;
            byte[] lb = lines[(int) number - 1].getBytes(StandardCharsets.UTF_8);
            String line = new String(lb, (int) lineOffset, lb.length - (int) lineOffset, StandardCharsets.UTF_8);
            String prefix = String.format("%4d | ", number);
            int sep = number > startLine ? 1 : 0;
            int sepCost = 2 * sep;
            int escaped = escapedLen(line);
            long cost = 2L * (escaped + sepCost) + prefix.length();
            String served;
            if (used + cost <= NOTE_READ_BUDGET_BYTES) {
                served = line;
            } else if (number == startLine) {
                long room = Math.max(0, NOTE_READ_BUDGET_BYTES - prefix.length()) / 2;
                var cut = new StringBuilder();
                long u = 0;
                for (int i = 0; i < line.length(); ) {
                    int cp = line.codePointAt(i);
                    String ch = new String(Character.toChars(cp));
                    int c = escapedLen(ch);
                    if (u + c > room) {
                        break;
                    }
                    u += c;
                    cut.append(ch);
                    i += Character.charCount(cp);
                }
                if (cut.isEmpty() && !line.isEmpty()) {
                    cut.appendCodePoint(line.codePointAt(0));
                }
                served = cut.toString();
                int servedBytes = served.getBytes(StandardCharsets.UTF_8).length;
                if (servedBytes < line.getBytes(StandardCharsets.UTF_8).length) {
                    lineCut = true;
                    cutOffset = lineOffset + servedBytes;
                }
            } else {
                break;
            }
            if (sep == 1) {
                body.append('\n');
                numbered.append('\n');
            }
            body.append(served);
            numbered.append(prefix).append(served);
            used += 2L * (escapedLen(served) + sepCost) + prefix.length();
            endLine = number;
            if (lineCut) {
                break;
            }
        }
        boolean truncated = lineCut
                || startLine > 1
                || startOffset > 0
                || endLine < total;
        var out = new LinkedHashMap<String, Object>();
        out.put("id", note.get("id"));
        out.put("title", note.get("title"));
        out.put("content", body.toString());
        out.put("numberedContent", numbered.toString());
        out.put("sourceWorkspaceId", target);
        out.put("sourceWorkspaceTitle", t.get("title"));
        out.put("branch", t.get("branch"));
        out.put("lineCount", (long) total);
        if (requested || truncated) {
            out.put("startLine", startLine);
            out.put("endLine", endLine);
            out.put("truncated", truncated);
            out.put("nextStartLine",
                    cutOffset != null
                            ? (Object) endLine
                            : endLine < total ? (Object) (endLine + 1) : null);
            out.put("nextStartOffset", cutOffset);
            if (startOffset > 0) {
                out.put("startOffset", startOffset);
            }
        }
        return out;
    }

    // ---- search (cross_workspace_search.rs) -----------------------------------------------------

    static final int SEARCH_DEFAULT_LIMIT = 20;
    static final int SEARCH_MAX_LIMIT = 100;
    static final int NOTES_PER_WORKSPACE = 3;

    /**
     * A typed PR reference: an exact canonical key, or a {@code /}-anchored key
     * suffix.
     */
    record PrSelector(String key, String suffix) {
        boolean matches(String k) {
            return key != null ? k.equals(key) : k.endsWith(suffix);
        }
    }

    record Search(String query, PrSelector pr, boolean includeRetired,
                  int limit) {}

    /**
     * {@code pull_request_key}: {@code host/owner/repo/pull/N}, lowercase, or
     * null.
     */
    static String pullRequestKey(String url) {
        String lower = url.strip().toLowerCase(Locale.ROOT);
        String rest = lower.startsWith("https://")
                ? lower.substring(8)
                : lower.startsWith("http://") ? lower.substring(7) : null;
        if (rest == null) {
            return null;
        }
        rest = rest.split("[?#]", -1)[0];
        String[] seg = rest.split("/", -1);
        if (seg.length < 5) {
            return null;
        }
        String host = seg[0].startsWith("www.") ? seg[0].substring(4) : seg[0];
        for (String x : new String[] {host, seg[1], seg[2]}) {
            if (x.isEmpty() || x.contains("@")) {
                return null;
            }
        }
        if (!seg[3].equals("pull")) {
            return null;
        }
        String n = seg[4];
        if (n.isEmpty() || n.startsWith("0") || !n.chars().allMatch(ch -> ch >= '0' && ch <= '9')) {
            return null;
        }
        return host
                + "/"
                + seg[1]
                + "/"
                + seg[2]
                + "/pull/"
                + n;
    }

    /** {@code PullRequestSelector::parse}. */
    static PrSelector parsePr(String input) {
        String trimmed = input.strip();
        String lower = trimmed.toLowerCase(Locale.ROOT);
        if (lower.startsWith("https://") || lower.startsWith("http://")) {
            String key = pullRequestKey(trimmed);
            return key == null ? null : new PrSelector(key, null);
        }
        int hash = lower.lastIndexOf('#');
        String repo = hash < 0 ? "" : lower.substring(0, hash).strip();
        String number = hash < 0 ? lower : lower.substring(hash + 1).strip();
        if (number.isEmpty() || number.startsWith("0") || !number.chars().allMatch(ch -> ch >= '0' && ch <= '9')) {
            return null;
        }
        if (repo.isEmpty()) {
            return new PrSelector(null, "/pull/" + number);
        }
        int slash = repo.indexOf('/');
        if (slash < 0) {
            return null;
        }
        String owner = repo.substring(0, slash);
        String name = repo.substring(slash + 1);
        for (String x : new String[] {owner, name}) {
            if (x.isEmpty()
                    || x.contains("/")
                    || x.contains("@")
                    || x.chars().anyMatch(Character::isWhitespace)) {
                return null;
            }
        }
        return new PrSelector(null, "/" + owner + "/" + name + "/pull/" + number);
    }

    /** {@code parse_search}: binding-level validation. */
    static Search parseSearch(Map<?, ?> args) {
        Object q = args.get("query");
        if (q != null && !(q instanceof String)) {
            throw new RpcException(RpcException.INVALID_PARAMS, "query must be a string", null);
        }
        String query = q == null || ((String) q).strip().isEmpty()
                ? null
                : ((String) q).strip();
        Object pr = args.get("pr");
        PrSelector selector = null;
        if (pr != null) {
            String raw;
            if (pr instanceof Number n) {
                raw = n instanceof Double d && d == Math.rint(d)
                        ? Long.toString(d.longValue())
                        : n.toString();
            } else if (pr instanceof String str) {
                raw = str;
            } else {
                throw new RpcException(RpcException.INVALID_PARAMS, "pr must be a number or a string", null);
            }
            selector = parsePr(raw);
            if (selector == null) {
                throw new RpcException(RpcException.INVALID_PARAMS, "pr `" + raw + "` is not a PR number, #number, owner/repo#number, or pull-request URL", null);
            }
        }
        if (query == null && selector == null) {
            throw new RpcException(RpcException.INVALID_PARAMS, "Provide a non-empty query, a pr, or both", null);
        }
        boolean includeRetired = false;
        if (args.containsKey("includeRetired")) {
            if (!(args.get("includeRetired") instanceof Boolean b)) {
                throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: `includeRetired` must be a boolean", null);
            }
            includeRetired = b;
        }
        int limit = SEARCH_DEFAULT_LIMIT;
        if (args.get("limit") != null) {
            if (!(args.get("limit") instanceof Long l) || l < 1 || l > SEARCH_MAX_LIMIT) {
                throw new RpcException(RpcException.INVALID_PARAMS, "limit must be an integer from 1 to " + SEARCH_MAX_LIMIT, null);
            }
            limit = l.intValue();
        }
        return new Search(query, selector, includeRetired, limit);
    }

    /**
     * {@code cross_workspace_search_op}: the repository's sibling set (or all
     * workspaces when {@code allowAllWorkspaces} is set).
     */
    Map<String, Object> searchSiblings(String ws, Search search) {
        var current = wsRow(ws);
        if (current == null) {
            throw RpcException.internal("Current workspace not found");
        }
        if (allowAllWorkspaces) {
            var candidates = new ArrayList<Map<String, Object>>();
            for (var w : allRows(search.includeRetired())) {
                if (!ws.equals(w.get("id")) && !"Deleted".equals(w.get("status"))) {
                    candidates.add(w);
                }
            }
            return searchWorkspaces(candidates, search, true);
        }
        if (!hasRepositoryIdentity(current)) {
            throw RpcException.internal("Current workspace is not associated with a repository");
        }
        var candidates = new ArrayList<Map<String, Object>>();
        for (var w : allRows(search.includeRetired())) {
            if (!ws.equals(w.get("id")) && shareRepository(current, w)) {
                candidates.add(w);
            }
        }
        return searchWorkspaces(candidates, search, false);
    }

    /**
     * {@code app_workspaces_search_op}: every workspace, optionally one GitHub
     * repository.
     */
    Map<String, Object> searchAll(Search search, String[] repository) {
        var candidates = new ArrayList<Map<String, Object>>();
        for (var w : allRows(search.includeRetired())) {
            if ("Deleted".equals(w.get("status"))) {
                continue;
            }
            if (repository != null && !Arrays.equals(githubIdentity(w), repository)) {
                continue;
            }
            candidates.add(w);
        }
        return searchWorkspaces(candidates, search, true);
    }

    private List<Map<String, Object>> allRows(boolean includeRetired) {
        String predicate = includeRetired ? "" : " AND status <> 'Retired'";
        return store.tx(db -> store.rows(db, "SELECT * FROM workspace WHERE id <> ?" + predicate + " ORDER BY created_at, id", WorkspaceService.CHIEF_ID));
    }

    private static List<Map<String, Object>> prInfos(Map<String, Object> w) {
        var out = new ArrayList<Map<String, Object>>();
        for (String col : List.of("pull_requests", "active_pull_request")) {
            if (!(w.get(col) instanceof String raw) || raw.isEmpty()) {
                continue;
            }
            try {
                Object v = Json.parse(raw);
                if (v instanceof List<?> l) {
                    l.forEach(x -> {
                        if (x instanceof Map<?, ?> m) {
                            @SuppressWarnings("unchecked")
                            var mm = (Map<String, Object>) m;
                            out.add(mm);
                        }
                    });
                } else if (v instanceof Map<?, ?> m) {
                    @SuppressWarnings("unchecked")
                    var mm = (Map<String, Object>) m;
                    out.add(mm);
                }
            } catch (RuntimeException e) {
                // unreadable column
            }
        }
        return out;
    }

    private static List<String> tags(Map<String, Object> w) {
        var out = new ArrayList<String>();
        if (w.get("label") instanceof String label && !label.isEmpty()) {
            out.add(label);
        }
        if (w.get("tags") instanceof String raw) {
            try {
                if (Json.parse(raw) instanceof List<?> l) {
                    l.forEach(t -> {
                        if (t instanceof String str) {
                            out.add(str);
                        }
                    });
                }
            } catch (RuntimeException e) {
                // no tags
            }
        }
        return out;
    }

    /** {@code search_workspaces} and {@code rank_matches}. */
    private Map<String, Object> searchWorkspaces(List<Map<String, Object>> candidates, Search search, boolean withRepository) {
        String query = search.query() == null ? "" : search.query();
        var terms = new ArrayList<String>();
        for (String t : query.strip().split("\\s+")) {
            if (!t.isEmpty()) {
                terms.add(t.toLowerCase(Locale.ROOT));
            }
        }
        String phrase = query.toLowerCase(Locale.ROOT);
        String expr = search.query() == null ? null : SearchService.ftsMatchExpr(search.query());
        record Scored(double score, String updatedAt, String id,
                      Map<String, Object> row) {}
        var scored = new ArrayList<Scored>();
        for (var w : candidates) {
            String wid = (String) w.get("id");
            var infos = new LinkedHashMap<String, Map<String, Object>>();
            for (var pr : prInfos(w)) {
                if (pr.get("url") instanceof String url) {
                    String key = pullRequestKey(url);
                    if (key != null) {
                        infos.put(key, pr);
                    }
                }
            }
            var matchedOn = new ArrayList<Object>();
            double score = 0;
            var prRows = new ArrayList<Object>();
            if (search.pr() != null) {
                for (var e : infos.entrySet()) {
                    if (search.pr().matches(e.getKey())) {
                        var row = new LinkedHashMap<String, Object>();
                        row.put("key", e.getKey());
                        row.put("url", e.getValue().get("url"));
                        row.put("linkedAt", w.get("updated_at"));
                        String last = e.getKey().substring(e.getKey().lastIndexOf('/') + 1);
                        row.put("number", Long.parseLong(last));
                        row.put("title", e.getValue().get("title"));
                        row.put("status", e.getValue().get("status"));
                        prRows.add(row);
                    }
                }
                if (prRows.isEmpty()) {
                    continue;
                }
                matchedOn.add("pullRequest");
                score += 1000;
            }
            var notes = new ArrayList<Object>();
            if (!terms.isEmpty()) {
                var prText = new ArrayList<String>();
                infos.forEach((k, v) ->
                        prText.add(v.get("title") instanceof String t ? t.toLowerCase(Locale.ROOT) : ""));
                prText.addAll(infos.keySet());
                String title = w.get("title") instanceof String t ? t : "";
                String[][] fields = {
                    {"title", title.toLowerCase(Locale.ROOT)},
                    {"branch", (w.get("branch") instanceof String b ? b : "").toLowerCase(Locale.ROOT)},
                    {"statusMessage", (w.get("status_message") instanceof String sm ? sm : "").toLowerCase(Locale.ROOT)},
                    {"tags", String.join(" ", tags(w)).toLowerCase(Locale.ROOT)},
                    {"pullRequestTitle", String.join(" ", prText)}};
                boolean meta = terms.stream().allMatch(t -> Arrays.stream(fields).anyMatch(f -> f[1].contains(t)));
                if (meta) {
                    for (String[] f : fields) {
                        if (terms.stream().anyMatch(f[1]::contains)) {
                            matchedOn.add(f[0]);
                            score += 100;
                        }
                    }
                    if (fields[0][1].contains(phrase)) {
                        score += 300;
                    }
                }
                if (expr != null && (search.pr() == null || !prRows.isEmpty())) {
                    var hits = store.tx(db -> store.searchNotesFts(db, expr, new NoteFtsOptions(wid, null, true, (long) NOTES_PER_WORKSPACE, null)));
                    if (!hits.isEmpty()) {
                        score += Math.max(0, Math.min(99, -hits.getFirst().rank()));
                        for (var hit : hits.subList(0, Math.min(NOTES_PER_WORKSPACE, hits.size()))) {
                            var n = new LinkedHashMap<String, Object>();
                            n.put("noteId", hit.noteId());
                            n.put("title", hit.title());
                            n.put("preview", SearchService.ftsPreview(hit.title()
                                    + " "
                                    + hit.content()
                                    + " "
                                    + String.join(" ", hit.tags()),
                                    query));
                            notes.add(n);
                        }
                        matchedOn.add("notes");
                        score += 1;
                    }
                }
                if (!meta && notes.isEmpty()) {
                    continue;
                }
            }
            var row = new LinkedHashMap<String, Object>();
            String title = w.get("title") instanceof String t && !t.isEmpty()
                    ? t
                    : "Untitled";
            row.put("id", wid);
            row.put("title", title);
            row.put("branch", w.get("branch"));
            row.put("status", w.get("status"));
            row.put("archived", w.get("archived") instanceof Long a && a != 0);
            row.put("updatedAt", w.get("updated_at"));
            row.put("matchedOn", matchedOn);
            if (!prRows.isEmpty()) {
                row.put("pullRequests", prRows);
            }
            if (!notes.isEmpty()) {
                row.put("notes", notes);
            }
            if (withRepository) {
                String[] id = githubIdentity(w);
                String owner = w.get("repository_owner") instanceof String o && !o.isEmpty()
                        ? o
                        : null;
                String name = w.get("repository_name") instanceof String nm && !nm.isEmpty()
                        ? nm
                        : null;
                row.put("repository",
                        id == null || owner == null || name == null
                                ? null
                                : owner + "/" + name);
                row.put("repositoryPath", repoPath(w));
            }
            scored.add(new Scored(score, String.valueOf(w.get("updated_at")), wid, row));
        }
        scored.sort((a, b) -> {
            int c = Double.compare(b.score(), a.score());
            if (c != 0) {
                return c;
            }
            c = b.updatedAt().compareTo(a.updatedAt());
            return c != 0 ? c : a.id().compareTo(b.id());
        });
        var matches = new ArrayList<Object>();
        for (int i = 0; i < Math.min(search.limit(), scored.size()); i++) {
            matches.add(scored.get(i).row());
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("matches", matches);
        out.put("truncated", scored.size() > search.limit());
        return out;
    }
}
