package dev.intentapp.intentd.service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.merge.Diff;
import dev.intentapp.intentd.merge.DiffOp;
import dev.intentapp.intentd.store.Store.NoteVersionRow;

/**
 * intentd's {@code line_attribution::attribute_lines} (a port of the FE {@code
 * attributeLines}): which stored version last changed each current line. Lines
 * are compared trimmed, through the same Myers diff as intentd ({@link Diff}, a
 * proven port of {@code similar}'s); that diff depends only on element
 * equality, so each distinct trimmed line becomes one integer.
 */
final class LineAttribution {
    private LineAttribution() {}

    /**
     * JS {@code split('\n')}: an empty string is one empty line; a trailing
     * line feed adds one.
     */
    private static String[] lines(String s) {
        return s.split("\n", -1);
    }

    /** FE {@code normalizeContent}: a trailing line feed unless empty. */
    private static String normalize(String content) {
        return content.isEmpty() || content.endsWith("\n")
                ? content
                : content + "\n";
    }

    /**
     * {@code build_line_mapping}: current line (0-based) → version line
     * (1-based), or 0 when unmatched.
     */
    private static int[] lineMapping(String versionContent, String currentContent) {
        String[] v = lines(normalize(versionContent));
        String[] c = lines(normalize(currentContent));
        Map<String, Integer> ids = new HashMap<>();
        int[] vIds = new int[v.length];
        int[] cIds = new int[c.length];
        for (int i = 0; i < v.length; i++) {
            vIds[i] = ids.computeIfAbsent(SetContentRules.trimUnicode(v[i]), k -> ids.size());
        }
        for (int i = 0; i < c.length; i++) {
            cIds[i] = ids.computeIfAbsent(SetContentRules.trimUnicode(c[i]), k -> ids.size());
        }
        int[] mapping = new int[c.length];
        int vIdx = 0;
        int cIdx = 0;
        for (DiffOp op : Diff.capture(vIds, cIds)) {
            switch (op.tag()) {
                case EQUAL -> {
                    for (int k = 0; k < op.oldLen(); k++) {
                        if (cIdx < mapping.length) {
                            mapping[cIdx] = vIdx + 1;
                        }
                        vIdx++;
                        cIdx++;
                    }
                }
                case DELETE -> vIdx += op.oldLen();
                case INSERT -> cIdx += op.newLen();
                case REPLACE -> {
                    vIdx += op.oldLen();
                    cIdx += op.newLen();
                }
            }
        }
        return mapping;
    }

    /**
     * {@code attribute_lines}: for each current line (0-based), the attributed
     * version, or null. {@code versions} run oldest to newest. Empty content
     * has no lines.
     */
    static NoteVersionRow[] attribute(String current, List<NoteVersionRow> versions) {
        String[] currentLines = lines(current);
        if (currentLines.length == 1 && currentLines[0].isEmpty()) {
            return new NoteVersionRow[0];
        }
        var attributed = new NoteVersionRow[currentLines.length];
        // Walk newest to oldest.
        for (int v = versions.size() - 1; v >= 0; v--) {
            NoteVersionRow version = versions.get(v);
            NoteVersionRow prev = v > 0 ? versions.get(v - 1) : null;
            int[] currentToVersion = lineMapping(version.content(), current);
            int[] versionToPrev = prev != null ? lineMapping(prev.content(), version.content()) : null;
            String[] versionLines = lines(version.content());
            String[] prevLines = prev != null ? lines(prev.content()) : new String[0];
            for (int i = 0; i < currentLines.length; i++) {
                if (attributed[i] != null) {
                    continue;
                }
                int versionLineNum = i < currentToVersion.length ? currentToVersion[i] : 0;
                if (versionLineNum == 0) {
                    continue;
                }
                String versionLine = versionLineNum - 1 < versionLines.length ? versionLines[versionLineNum - 1] : "";
                boolean changed = false;
                if (prev == null) {
                    changed = true;
                } else {
                    int prevLineNum = versionLineNum - 1 < versionToPrev.length ? versionToPrev[versionLineNum - 1] : 0;
                    if (prevLineNum == 0) {
                        changed = true;
                    } else {
                        String prevLine = prevLineNum - 1 < prevLines.length ? prevLines[prevLineNum - 1] : "";
                        // A whitespace-only change only sets intentd's internal isWhitespaceOnly flag,
                        // which the wire payload does not carry.
                        if (!versionLine.equals(prevLine) && !SetContentRules.trimUnicode(versionLine).equals(SetContentRules.trimUnicode(prevLine))) {
                            changed = true;
                        }
                    }
                }
                if (changed || prev == null) {
                    attributed[i] = version;
                }
            }
        }
        return attributed;
    }
}
