package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * intentd's cross-workspace reads ({@code crossWorkspace.listSiblings} /
 * {@code listNotes} / {@code readNote}): same-repository siblings, or a
 * direct lineage relative or lineage sibling in any repository. The
 * {@code ws.crossWorkspace} bindings add links on top.
 */
public final class CrossWorkspace {
    static final int NOTE_READ_BUDGET_BYTES = 480_000;

    private final Store store;

    public CrossWorkspace(Store store) {
        this.store = store;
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
}
