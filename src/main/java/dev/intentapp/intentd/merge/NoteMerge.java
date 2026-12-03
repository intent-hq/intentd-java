package dev.intentapp.intentd.merge;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/**
 * Port of intentd's {@code intent-services/src/note_merge.rs}: the pure
 * three-way character merge behind {@code note.setContent}, and the
 * checkbox-marker repair. Text is handled per Unicode scalar value (code
 * point), as Rust's {@code char}.
 *
 * <p>Rules: non-overlapping hunks from either side apply; hunks from both sides
 * over the same base span form one conflicting cluster rendered as the current
 * variant followed by the incoming one; identical edits apply once; pure
 * insertions at one offset both apply, current's first.
 */
public final class NoteMerge {
    private NoteMerge() {}

    /**
     * Merged text, the number of conflicting base spans, and each conflict's
     * range in {@code text} as UTF-16 indices (Rust reports byte ranges; both
     * are monotone in the same boundaries).
     */
    public record Outcome(String text, int conflictingSpans, List<int[]> conflictRanges) {}

    private static final int CURRENT = 0;
    private static final int INCOMING = 1;

    /**
     * Base chars {@code [start, end)} become {@code replacement}; a pure
     * insertion has start == end.
     */
    private record Hunk(int start, int end, int side,
                        int[] replacement) {}

    private static List<Hunk> hunks(int[] base, int[] other, int side) {
        var out = new ArrayList<Hunk>();
        for (DiffOp op : Diff.capture(base, other)) {
            switch (op.tag()) {
                case EQUAL -> {}
                case DELETE -> out.add(new Hunk(op.oldIndex(), op.oldIndex() + op.oldLen(), side,
                        new int[0]));
                case INSERT -> out.add(
                        new Hunk(
                                op.oldIndex(),
                                op.oldIndex(),
                                side,
                                Arrays.copyOfRange(other, op.newIndex(), op.newIndex() + op.newLen())));
                case REPLACE -> out.add(
                        new Hunk(
                                op.oldIndex(),
                                op.oldIndex() + op.oldLen(),
                                side,
                                Arrays.copyOfRange(other, op.newIndex(), op.newIndex() + op.newLen())));
            }
        }
        return out;
    }

    /** One side's hunks of a cluster applied to {@code base[start, end)}. */
    private static int[] variant(List<Hunk> cluster, int side, int[] base,
            int start, int end) {
        var out = new IntBuffer();
        int cursor = start;
        for (Hunk h : cluster) {
            if (h.side == side) {
                out.add(base, cursor, h.start);
                out.add(h.replacement, 0, h.replacement.length);
                cursor = h.end;
            }
        }
        out.add(base, cursor, end);
        return out.toArray();
    }

    /**
     * Merges {@code incoming}'s edits (relative to {@code base}) onto {@code
     * current}.
     */
    public static Outcome threeWayMerge(String baseText, String currentText, String incomingText) {
        if (baseText.equals(currentText) || currentText.equals(incomingText)) {
            return new Outcome(incomingText, 0, List.of());
        }
        if (baseText.equals(incomingText)) {
            return new Outcome(currentText, 0, List.of());
        }
        int[] base = baseText.codePoints().toArray();
        int[] current = currentText.codePoints().toArray();
        int[] incoming = incomingText.codePoints().toArray();

        var all = new ArrayList<>(hunks(base, current, CURRENT));
        all.addAll(hunks(base, incoming, INCOMING));
        // Stable, like Rust's sort_by_key.
        all.sort(Comparator.comparingInt(Hunk::start)
                .thenComparingInt(Hunk::end)
                .thenComparingInt(Hunk::side));

        var out = new IntBuffer();
        int conflictingSpans = 0;
        var conflictChars = new ArrayList<int[]>();
        int copied = 0;
        int i = 0;
        while (i < all.size()) {
            int start = all.get(i).start;
            int end = all.get(i).end;
            int j = i + 1;
            while (j < all.size()) {
                Hunk h = all.get(j);
                boolean overlaps = h.start < end;
                // A same-side hunk touching the cluster end keeps that writer's text contiguous.
                boolean continues = false;
                if (h.start == end) {
                    for (int c = i; c < j; c++) {
                        if (all.get(c).side == h.side) {
                            continues = true;
                            break;
                        }
                    }
                }
                // Pure insertions at one offset are compared so an identical one applies once.
                boolean sameOffsetInsertion = h.start == start && h.end == start && end == start;
                if (!(overlaps || continues || sameOffsetInsertion)) {
                    break;
                }
                end = Math.max(end, h.end);
                j++;
            }
            List<Hunk> cluster = all.subList(i, j);

            out.add(base, copied, start);
            boolean hasCur = cluster.stream().anyMatch(h -> h.side == CURRENT);
            boolean hasInc = cluster.stream().anyMatch(h -> h.side == INCOMING);
            if (hasCur && hasInc) {
                int[] cur = variant(cluster, CURRENT, base, start, end);
                int[] inc = variant(cluster, INCOMING, base, start, end);
                int renderedAt = out.size();
                out.add(cur, 0, cur.length);
                if (!Arrays.equals(cur, inc)) {
                    out.add(inc, 0, inc.length);
                    // Distinct insertions at one offset both apply; only a rewritten span conflicts.
                    if (end > start) {
                        conflictingSpans++;
                        conflictChars.add(new int[] {renderedAt, out.size()});
                    }
                }
            } else if (hasCur) {
                int[] v = variant(cluster, CURRENT, base, start, end);
                out.add(v, 0, v.length);
            } else {
                int[] v = variant(cluster, INCOMING, base, start, end);
                out.add(v, 0, v.length);
            }
            copied = end;
            i = j;
        }
        out.add(base, copied, base.length);

        int[] merged = out.toArray();
        String text = new String(merged, 0, merged.length);
        var ranges = new ArrayList<int[]>();
        for (int[] r : conflictChars) {
            ranges.add(new int[] {text.offsetByCodePoints(0, r[0]), text.offsetByCodePoints(0, r[1])});
        }
        return new Outcome(text, conflictingSpans, ranges);
    }

    /** Whitespace {@code note_ops::match_task_line} skips around a bullet. */
    private static boolean isJsSpace(char c) {
        return c == ' '
                || c == '\t'
                || c == '\n'
                || c == '\r'
                || c == '\u000b'
                || c == '\u000c';
    }

    /** Checkbox characters accepted inside {@code [ ]}. */
    private static boolean isMarker(char c) {
        return c == ' '
                || c == 'x'
                || c == 'X'
                || c == '/';
    }

    /** The repaired text and the number of repaired lines. */
    public record Repair(String text, int repaired) {}

    /**
     * Collapses checkbox markers a conflicting merge left with both variants
     * concatenated ({@code - [x ] …}) back to one valid marker, keeping the
     * first (current) character. Only a marker whose bracket run overlaps one
     * of {@code conflicts} is repaired.
     */
    public static Repair repairCheckboxMarkers(String merged, List<int[]> conflicts) {
        if (conflicts.isEmpty()) {
            return new Repair(merged, 0);
        }
        int repaired = 0;
        var out = new StringBuilder(merged.length());
        int lineStart = 0;
        int from = 0;
        boolean first = true;
        while (true) {
            int nl = merged.indexOf('\n', from);
            String line = nl < 0 ? merged.substring(from) : merged.substring(from, nl);
            if (!first) {
                out.append('\n');
            }
            first = false;
            Collapsed c = collapseMarker(line);
            if (c != null) {
                int runStart = lineStart + c.runStart;
                int runEnd = lineStart + c.runEnd;
                boolean hit = false;
                for (int[] r : conflicts) {
                    if (r[0] < runEnd && runStart < r[1]) {
                        hit = true;
                        break;
                    }
                }
                if (hit) {
                    repaired++;
                    out.append(c.fixed);
                } else {
                    out.append(line);
                }
            } else {
                out.append(line);
            }
            lineStart += line.length() + 1;
            if (nl < 0) {
                break;
            }
            from = nl + 1;
        }
        return new Repair(out.toString(), repaired);
    }

    private record Collapsed(String fixed, int runStart, int runEnd) {}

    /**
     * A line with a {@code [} + two-or-more marker chars + {@code ]} bullet
     * marker reduced to its first char.
     */
    private static Collapsed collapseMarker(String line) {
        int i = 0;
        int n = line.length();
        while (i < n && isJsSpace(line.charAt(i))) {
            i++;
        }
        if (i >= n || (line.charAt(i) != '-' && line.charAt(i) != '*')) {
            return null;
        }
        i++;
        while (i < n && isJsSpace(line.charAt(i))) {
            i++;
        }
        if (i >= n || line.charAt(i) != '[') {
            return null;
        }
        int boxStart = i++;
        if (i >= n || !isMarker(line.charAt(i))) {
            return null;
        }
        char firstMarker = line.charAt(i++);
        int markers = 1;
        int close;
        while (true) {
            if (i >= n) {
                return null;
            }
            char c = line.charAt(i);
            if (c == ']') {
                close = i;
                break;
            }
            if (!isMarker(c)) {
                return null;
            }
            markers++;
            i++;
        }
        if (markers < 2) {
            return null;
        }
        return new Collapsed(line.substring(0, boxStart)
                + "["
                + firstMarker
                + "]"
                + line.substring(close + 1),
                boxStart, close + 1);
    }

    /** A growable int array. */
    private static final class IntBuffer {
        private int[] a = new int[16];
        private int size;

        void add(int[] src, int from, int to) {
            int len = to - from;
            if (len <= 0) {
                return;
            }
            if (size + len > a.length) {
                a = Arrays.copyOf(a,
                        Math.max(a.length * 2, size + len));
            }
            System.arraycopy(src, from, a, size, len);
            size += len;
        }

        int size() {
            return size;
        }

        int[] toArray() {
            return Arrays.copyOf(a, size);
        }
    }
}
