package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * Comment anchors in note markdown, ported from intentd's {@code note_ops}:
 * {@code comment.add} wraps the commented text in {@code
 * <!--anchor:<id>:start-->} ... {@code <!--anchor:<id>:end-->}; later writes
 * keep, recover or drop these markers. Offsets are UTF-16 indexes into Java
 * strings; where intentd compares byte counts (the stale-context rescue
 * score), the same counts are taken in UTF-8.
 */
final class Anchors {
    private Anchors() {}

    static final String MARKER_PREFIX = "<!--anchor:";

    /** {@code ANCHOR_CONTEXT_LEN}: characters of context stored on add. */
    static final int CONTEXT_LEN = 50;

    private static final int MIN_RESCUE_CONTEXT_OVERLAP = 4;

    /** An anchor span {@code [from, to)} and its 1-based line. */
    record Span(int from, int to, int line) {}

    static String startMarker(String id) {
        return MARKER_PREFIX + id + ":start-->";
    }

    static String endMarker(String id) {
        return MARKER_PREFIX + id + ":end-->";
    }

    // ---- search ------------------------------------------------------------------------------

    /** {@code find_all_occurrences}: non-overlapping match offsets. */
    private static List<Integer> occurrences(String content, String search) {
        var out = new ArrayList<Integer>();
        if (search.isEmpty()) {
            return out;
        }
        int from = 0;
        int idx;
        while ((idx = content.indexOf(search, from)) >= 0) {
            out.add(idx);
            from = idx + search.length();
        }
        return out;
    }

    private static int lineOf(String content, int idx) {
        int line = 1;
        for (int i = 0; i < idx; i++) {
            if (content.charAt(i) == '\n') {
                line++;
            }
        }
        return line;
    }

    /**
     * {@code find_and_anchor_text}: the unique {@code target} inside the unique
     * {@code context}; a context not found verbatim is retried on the
     * plaintext projection. Failures are {@code -32602}.
     */
    static Span findAndAnchor(String content, String context, String target) {
        List<Integer> ctx = occurrences(content, context);
        if (ctx.size() > 1) {
            throw RpcException.invalidParams("The search context appears multiple times in the document.");
        }
        if (ctx.isEmpty()) {
            int[] r = plaintextFallback(content, context, target);
            return new Span(r[0], r[1], lineOf(content, r[0]));
        }
        int rel = context.indexOf(target);
        if (rel < 0) {
            throw RpcException.invalidParams("The comment target was not found within the search context.");
        }
        if (occurrences(context, target).size() > 1) {
            throw RpcException.invalidParams("The comment target appears multiple times within the search context.");
        }
        int from = ctx.get(0) + rel;
        return new Span(from, from + target.length(), lineOf(content, from));
    }

    /** {@code is_normalized_away}. */
    private static boolean normalizedAway(int c) {
        return SetContentRules.isUnicodeWhiteSpace(c) || "*_`~[]@".indexOf(c) >= 0;
    }

    private static String normalizeNeedle(String s) {
        var out = new StringBuilder();
        s.codePoints()
         .filter(c -> !normalizedAway(c))
         .forEach(out::appendCodePoint);
        return out.toString();
    }

    /** {@code list_marker_len}. */
    private static int listMarkerLen(String line) {
        if (line.isEmpty()) {
            return 0;
        }
        char c = line.charAt(0);
        if (c == '-' || c == '*' || c == '+') {
            return line.length() > 1 && line.charAt(1) == ' '
                    ? 2
                    : 0;
        }
        if (c >= '0' && c <= '9') {
            int digits = 0;
            while (digits < line.length() && line.charAt(digits) >= '0' && line.charAt(digits) <= '9') {
                digits++;
            }
            if (digits + 1 < line.length()
                    && (line.charAt(digits) == '.' || line.charAt(digits) == ')')
                    && line.charAt(digits + 1) == ' ') {
                return digits + 2;
            }
        }
        return 0;
    }

    /** The plaintext rendering and, per UTF-16 unit, its start in the markdown. */
    private record Projection(String text, int[] map) {}

    /** {@code plaintext_projection}. */
    private static Projection project(String md) {
        var text = new StringBuilder();
        var map = new int[md.length()];
        int n = 0;
        int i = 0;
        boolean lineStart = true;
        while (i < md.length()) {
            if (md.startsWith("<!--", i)) {
                int close = md.indexOf("-->", i);
                if (close >= 0) {
                    i = close + 3;
                    continue;
                }
            }
            if (lineStart) {
                lineStart = false;
                int lineEnd = md.indexOf('\n', i);
                String line = md.substring(i, lineEnd < 0 ? md.length() : lineEnd);
                int indent = 0;
                while (indent < line.length() && (line.charAt(indent) == ' ' || line.charAt(indent) == '\t')) {
                    indent++;
                }
                String body = line.substring(indent);
                int hashes = 0;
                while (hashes < body.length() && body.charAt(hashes) == '#') {
                    hashes++;
                }
                int skip;
                if (hashes >= 1
                        && hashes <= 6
                        && hashes < body.length()
                        && (body.charAt(hashes) == ' ' || body.charAt(hashes) == '\t')) {
                    skip = hashes + 1;
                } else if (body.startsWith("> ")) {
                    skip = 2;
                } else {
                    skip = listMarkerLen(body);
                }
                i += indent + skip;
                continue;
            }
            int ch = md.codePointAt(i);
            int len = Character.charCount(ch);
            if (ch == '\n') {
                lineStart = true;
                i += len;
                continue;
            }
            if (normalizedAway(ch)) {
                if (ch == ']' && md.startsWith("(", i + 1)) {
                    int close = md.indexOf(')', i + 1);
                    if (close >= 0) {
                        i = close + 1;
                        continue;
                    }
                }
                i += len;
                continue;
            }
            text.appendCodePoint(ch);
            for (int k = 0; k < len; k++) {
                map[n++] = i;
            }
            i += len;
        }
        return new Projection(text.toString(), Arrays.copyOf(map, n));
    }

    private static int utf8Len(int cp) {
        return cp < 0x80
                ? 1
                : cp < 0x800
                        ? 2
                        : cp < 0x10000 ? 3 : 4;
    }

    /**
     * {@code suffix_overlap}: UTF-8 bytes of the longest common suffix, in
     * whole characters.
     */
    private static int suffixOverlap(String needle, String hay) {
        int a = needle.length();
        int b = hay.length();
        int bytes = 0;
        while (a > 0 && b > 0) {
            int ca = needle.codePointBefore(a);
            int cb = hay.codePointBefore(b);
            if (ca != cb) {
                break;
            }
            bytes += utf8Len(ca);
            a -= Character.charCount(ca);
            b -= Character.charCount(cb);
        }
        return bytes;
    }

    /** {@code prefix_overlap}. */
    private static int prefixOverlap(String needle, String hay) {
        int a = 0;
        int bytes = 0;
        while (a < needle.length() && a < hay.length()) {
            int ca = needle.codePointAt(a);
            if (ca != hay.codePointAt(a)) {
                break;
            }
            bytes += utf8Len(ca);
            a += Character.charCount(ca);
        }
        return bytes;
    }

    private static RpcException contextNotFound() {
        return RpcException.invalidParams("Could not find the search context in the document.");
    }

    /** {@code rescue_target_position}: (projection index, needle length). */
    private static int[] rescue(String proj, String ctx, String tgt) {
        if (occurrences(ctx, tgt).size() > 1) {
            throw RpcException.invalidParams("The comment target appears multiple times within the search context.");
        }
        int rel = ctx.indexOf(tgt);
        if (rel < 0) {
            throw RpcException.invalidParams("The comment target was not found within the search context.");
        }
        String before = ctx.substring(0, rel);
        String after = ctx.substring(rel + tgt.length());
        int bestScore = -1;
        int bestPos = -1;
        boolean tied = false;
        int from = 0;
        int pos;
        while ((pos = proj.indexOf(tgt, from)) >= 0) {
            from = pos + tgt.length();
            int score = suffixOverlap(before, proj.substring(0, pos)) + prefixOverlap(after, proj.substring(pos + tgt.length()));
            if (bestPos >= 0 && score < bestScore) {
                continue;
            }
            if (bestPos >= 0 && score == bestScore) {
                tied = true;
            } else {
                bestScore = score;
                bestPos = pos;
                tied = false;
            }
        }
        if (bestPos < 0 || bestScore < MIN_RESCUE_CONTEXT_OVERLAP) {
            throw contextNotFound();
        }
        if (tied) {
            throw RpcException.invalidParams("The comment target appears multiple times in the document.");
        }
        return new int[] {bestPos, tgt.length()};
    }

    /** {@code plaintext_fallback_anchor}: {from, to} in the markdown. */
    private static int[] plaintextFallback(String content, String context, String target) {
        String ctx = normalizeNeedle(context);
        if (ctx.isEmpty()) {
            throw contextNotFound();
        }
        Projection proj = project(content);
        List<Integer> found = occurrences(proj.text(), ctx);
        if (found.size() > 1) {
            throw RpcException.invalidParams("The search context appears multiple times in the document.");
        }
        String tgt = normalizeNeedle(target);
        int pos;
        int len;
        if (!found.isEmpty()) {
            if (tgt.isEmpty() || !ctx.contains(tgt)) {
                throw RpcException.invalidParams("The comment target was not found within the search context.");
            }
            if (occurrences(ctx, tgt).size() > 1) {
                throw RpcException.invalidParams("The comment target appears multiple times within the search context.");
            }
            pos = found.get(0) + ctx.indexOf(tgt);
            len = tgt.length();
        } else {
            if (tgt.isEmpty()) {
                throw RpcException.invalidParams("The comment target was not found within the search context.");
            }
            int[] r = rescue(proj.text(), ctx, tgt);
            pos = r[0];
            len = r[1];
        }
        int from = proj.map()[pos];
        int lastStart = proj.map()[pos + len - 1];
        return new int[] {from, lastStart + Character.charCount(content.codePointAt(lastStart))};
    }

    // ---- context and markers -----------------------------------------------------------------

    /** {@code context_before}: up to 50 characters before {@code pos}. */
    static String contextBefore(String content, int pos) {
        int start = pos;
        for (int k = 0;
             k < CONTEXT_LEN && start > 0;
             k++) {
            start -= Character.charCount(content.codePointBefore(start));
        }
        return content.substring(start, pos);
    }

    /** {@code context_after}: up to 50 characters from {@code pos}. */
    static String contextAfter(String content, int pos) {
        int end = pos;
        for (int k = 0;
             k < CONTEXT_LEN && end < content.length();
             k++) {
            end += Character.charCount(content.codePointAt(end));
        }
        return content.substring(pos, end);
    }

    /** {@code is_canonical_uuid}: 8-4-4-4-12 hex digits. */
    static boolean isCanonicalUuid(String id) {
        if (id.length() != 36) {
            return false;
        }
        for (int i = 0; i < 36; i++) {
            char c = id.charAt(i);
            boolean ok = i == 8
                            || i == 13
                            || i == 18
                            || i == 23
                    ? c == '-'
                    : (c >= '0' && c <= '9')
                            || (c >= 'a' && c <= 'f')
                            || (c >= 'A' && c <= 'F');
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code parse_uuid_anchor_marker}: {id, length} of a real marker at
     * {@code at}, or null.
     */
    private static Object[] parseMarker(String s, int at) {
        if (!s.startsWith(MARKER_PREFIX, at)) {
            return null;
        }
        int idStart = at + MARKER_PREFIX.length();
        int colon = s.indexOf(':', idStart);
        if (colon < 0) {
            return null;
        }
        String id = s.substring(idStart, colon);
        if (!isCanonicalUuid(id)) {
            return null;
        }
        for (String role : new String[] {"start-->", "end-->", "point-->"}) {
            if (s.startsWith(role, colon + 1)) {
                return new Object[] {id, colon + 1 + role.length() - at};
            }
        }
        return null;
    }

    /**
     * {@code strip_anchor_marker_text}: drop every {@code <!--anchor:} ... up
     * to the next {@code -->}, to a fixpoint.
     */
    static String stripMarkerText(String s) {
        String cur = s;
        while (true) {
            var out = new StringBuilder();
            int i = 0;
            boolean changed = false;
            int pos;
            while ((pos = cur.indexOf(MARKER_PREFIX, i)) >= 0) {
                int close = cur.indexOf("-->", pos);
                if (close < 0) {
                    break;
                }
                out.append(cur, i, pos);
                i = close + 3;
                changed = true;
            }
            out.append(cur, i, cur.length());
            if (!changed) {
                return out.toString();
            }
            cur = out.toString();
        }
    }

    /**
     * {@code scrub_phantom_anchor_markers}: drop real markers whose id is not
     * live.
     */
    static String scrubPhantoms(String content, Set<String> liveIds) {
        var out = new StringBuilder();
        int i = 0;
        int pos;
        while ((pos = content.indexOf(MARKER_PREFIX, i)) >= 0) {
            out.append(content, i, pos);
            Object[] m = parseMarker(content, pos);
            if (m == null) {
                out.append(MARKER_PREFIX);
                i = pos + MARKER_PREFIX.length();
                continue;
            }
            int len = (int) m[1];
            if (liveIds.contains((String) m[0])) {
                out.append(content, pos, pos + len);
            }
            i = pos + len;
        }
        return out.append(content.substring(i)).toString();
    }

    static String removeMarkers(String markdown, String id) {
        return markdown.replace(startMarker(id), "").replace(endMarker(id), "");
    }

    enum State {
        HEALTHY,
        MISSING,
        PARTIAL_START_ONLY,
        PARTIAL_END_ONLY,
        DEGENERATE
    }

    /** {@code classify_anchor_state}. */
    static State classify(String markdown, String id) {
        String sp = startMarker(id);
        int s = markdown.indexOf(sp);
        int e = markdown.indexOf(endMarker(id));
        if (s < 0 && e < 0) {
            return State.MISSING;
        }
        if (e < 0) {
            return State.PARTIAL_START_ONLY;
        }
        if (s < 0) {
            return State.PARTIAL_END_ONLY;
        }
        int textStart = s + sp.length();
        if (textStart > e) {
            return State.DEGENERATE;
        }
        return SetContentRules.trimUnicode(markdown.substring(textStart, e)).isEmpty() ? State.DEGENERATE : State.HEALTHY;
    }

    /**
     * {@code recover_partial_anchor}: the markdown with the missing marker
     * restored next to the stored context's neighbor word, or null.
     */
    static String recoverPartial(String markdown, String id, String before,
            String after) {
        int s = markdown.indexOf(startMarker(id));
        int e = markdown.indexOf(endMarker(id));
        if ((s < 0) == (e < 0)) {
            return null;
        }
        if (e < 0) {
            int textStart = s + startMarker(id).length();
            String neighbor = leadingWord(after == null ? "" : after);
            if (neighbor.isEmpty()) {
                return null;
            }
            int rel = markdown.indexOf(neighbor, textStart);
            if (rel < 0) {
                return null;
            }
            int at = rel;
            while (at > textStart && SetContentRules.isUnicodeWhiteSpace(markdown.codePointBefore(at))) {
                at -= Character.charCount(markdown.codePointBefore(at));
            }
            return markdown.substring(0, at) + endMarker(id) + markdown.substring(at);
        }
        String neighbor = trailingWord(before == null ? "" : before);
        if (neighbor.isEmpty()) {
            return null;
        }
        int idx = markdown.substring(0, e).lastIndexOf(neighbor);
        if (idx < 0) {
            return null;
        }
        int at = idx + neighbor.length();
        while (at < e && SetContentRules.isUnicodeWhiteSpace(markdown.codePointAt(at))) {
            at += Character.charCount(markdown.codePointAt(at));
        }
        return markdown.substring(0, at) + startMarker(id) + markdown.substring(at);
    }

    private static String leadingWord(String s) {
        String t = SetContentRules.trimUnicodeStart(s);
        int i = 0;
        while (i < t.length() && !SetContentRules.isUnicodeWhiteSpace(t.codePointAt(i))) {
            i += Character.charCount(t.codePointAt(i));
        }
        return t.substring(0, i);
    }

    private static String trailingWord(String s) {
        String t = trimEnd(s);
        int i = t.length();
        while (i > 0 && !SetContentRules.isUnicodeWhiteSpace(t.codePointBefore(i))) {
            i -= Character.charCount(t.codePointBefore(i));
        }
        return t.substring(i);
    }

    private static String trimEnd(String s) {
        int end = s.length();
        while (end > 0 && SetContentRules.isUnicodeWhiteSpace(s.codePointBefore(end))) {
            end -= Character.charCount(s.codePointBefore(end));
        }
        return s.substring(0, end);
    }

    // ---- re-anchoring before a write ---------------------------------------------------------

    /** A root comment as the re-anchor pass needs it. */
    record Anchored(String id, boolean isReply, boolean orphaned,
                    String before, String after) {}

    /** {@code ReanchorPlan}: the content to store and the comments to orphan. */
    record Plan(String content, List<String> orphaned) {}

    /**
     * {@code reanchor_note_comments}: keep healthy anchors, recover partial
     * ones from the stored context, orphan and scrub the rest, then drop
     * markers of ids that are not live.
     */
    static Plan reanchor(List<Anchored> comments, String content) {
        var live = new HashSet<String>();
        for (Anchored c : comments) {
            if (!c.orphaned()) {
                live.add(c.id());
            }
        }
        String current = content;
        var orphaned = new ArrayList<String>();
        for (Anchored c : comments) {
            if (c.isReply() || c.orphaned()) {
                continue;
            }
            switch (classify(current, c.id())) {
                case HEALTHY -> {}
                case MISSING -> {
                    live.remove(c.id());
                    orphaned.add(c.id());
                }
                case DEGENERATE -> {
                    live.remove(c.id());
                    current = removeMarkers(current, c.id());
                    orphaned.add(c.id());
                }
                case PARTIAL_START_ONLY, PARTIAL_END_ONLY -> {
                    String recovered = recoverPartial(current, c.id(), c.before(),
                            c.after());
                    if (recovered != null) {
                        current = recovered;
                    } else {
                        live.remove(c.id());
                        current = removeMarkers(current, c.id());
                        orphaned.add(c.id());
                    }
                }
            }
        }
        return new Plan(scrubPhantoms(current, live), orphaned);
    }

    // ---- note.edit across markers ------------------------------------------------------------

    /**
     * {@code marker_stripped_edit}: the first match of {@code oldText} in the
     * markdown with real markers removed, as {from, to, replacement}; null
     * without a match.
     */
    static Object[] markerStrippedEdit(String md, String oldText, String newText) {
        if (oldText.isEmpty()) {
            return null;
        }
        var text = new StringBuilder();
        var map = new int[md.length()];
        int n = 0;
        record Marker(int proj, int start, int end) {}
        var markers = new ArrayList<Marker>();
        int i = 0;
        while (i < md.length()) {
            Object[] m = parseMarker(md, i);
            if (m != null) {
                int len = (int) m[1];
                markers.add(new Marker(text.length(), i, i + len));
                i += len;
                continue;
            }
            int len = Character.charCount(md.codePointAt(i));
            text.append(md, i, i + len);
            for (int k = 0; k < len; k++) {
                map[n++] = i + k;
            }
            i += len;
        }
        if (markers.isEmpty()) {
            return null;
        }
        int start = text.indexOf(oldText);
        if (start < 0) {
            return null;
        }
        int end = start + oldText.length();
        int from = map[start];
        int to = map[end - 1] + 1;
        var inside = new ArrayList<Object[]>();
        for (Marker m : markers) {
            if (m.start() > from && m.start() < to) {
                inside.add(new Object[] {m.proj() - start, md.substring(m.start(), m.end())});
            }
        }
        return new Object[] {from, to, carryMarkers(oldText, newText, inside)};
    }

    /**
     * {@code carry_anchor_markers}: put markers that sat inside a replaced
     * span back into its replacement.
     */
    private static String carryMarkers(String oldText, String newText, List<Object[]> markers) {
        if (markers.isEmpty()) {
            return newText;
        }
        int lo = oldText.length();
        int ln = newText.length();
        int prefix = 0;
        while (prefix < lo && prefix < ln && oldText.charAt(prefix) == newText.charAt(prefix)) {
            prefix++;
        }
        if (prefix > 0
                && prefix < lo
                && Character.isLowSurrogate(oldText.charAt(prefix))
                && Character.isHighSurrogate(oldText.charAt(prefix - 1))) {
            prefix--;
        }
        int suffix = 0;
        while (suffix < lo && suffix < ln && oldText.charAt(lo - 1 - suffix) == newText.charAt(ln - 1 - suffix)) {
            suffix++;
        }
        suffix = Math.min(suffix, Math.min(lo, ln) - prefix);
        int cut = lo - suffix;
        if (suffix > 0
                && cut > 0
                && cut < lo
                && Character.isLowSurrogate(oldText.charAt(cut))
                && Character.isHighSurrogate(oldText.charAt(cut - 1))) {
            suffix--;
        }
        int oldMidEnd = lo - suffix;
        int newMidEnd = ln - suffix;
        final int pre = prefix;
        String newMid = newText.substring(prefix, newMidEnd);
        record Placed(int pos, int idx, String marker) {}
        var placed = new ArrayList<Placed>();
        for (int idx = 0; idx < markers.size(); idx++) {
            int k = (int) markers.get(idx)[0];
            String marker = (String) markers.get(idx)[1];
            String id = markerId(marker);
            boolean isEnd = markerIsEnd(marker);
            boolean inPrefix = k <= pre;
            boolean inSuffix = k >= oldMidEnd;
            Integer target = null;
            if (isEnd) {
                target = inSuffix
                        ? Integer.valueOf(k + ln - lo)
                        : inPrefix ? Integer.valueOf(k) : null;
            } else {
                target = inPrefix
                        ? Integer.valueOf(k)
                        : inSuffix ? Integer.valueOf(k + ln - lo) : null;
            }
            if (target == null) {
                Integer partner = null;
                for (Object[] p : markers) {
                    int pk = (int) p[0];
                    String pm = (String) p[1];
                    if (markerId(pm).equals(id)
                            && markerIsEnd(pm) == !isEnd
                            && !(pk <= pre)
                            && !(pk >= oldMidEnd)) {
                        partner = pk;
                        break;
                    }
                }
                if (partner != null) {
                    int ks = isEnd ? partner : k;
                    int ke = isEnd ? k : partner;
                    if (ks <= ke) {
                        int rel = newMid.indexOf(oldText.substring(ks, ke));
                        if (rel >= 0) {
                            target = pre + rel + (isEnd ? ke - ks : 0);
                        }
                    }
                }
            }
            if (target != null) {
                placed.add(new Placed(target, idx, marker));
            }
        }
        placed.sort(Comparator.comparingInt(Placed::pos).thenComparingInt(Placed::idx));
        var out = new StringBuilder();
        int cursor = 0;
        for (Placed p : placed) {
            out.append(newText, cursor, p.pos()).append(p.marker());
            cursor = p.pos();
        }
        return out.append(newText.substring(cursor)).toString();
    }

    private static String markerId(String marker) {
        String body = marker.substring(MARKER_PREFIX.length());
        return body.substring(0, body.indexOf(':'));
    }

    private static boolean markerIsEnd(String marker) {
        String body = marker.substring(MARKER_PREFIX.length());
        return body.startsWith("end", body.indexOf(':') + 1);
    }

    /** UTF-8 size, for callers that report byte lengths. */
    static int bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8).length;
    }
}
