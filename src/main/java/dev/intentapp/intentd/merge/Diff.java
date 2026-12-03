package dev.intentapp.intentd.merge;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.merge.DiffHook.Capture;
import dev.intentapp.intentd.merge.DiffHook.Replace;

/**
 * Port of {@code similar::capture_diff_slices(Algorithm::Myers, ..)} from
 * similar 3.2.1, the diff intentd's note merge uses: the Myers preflight
 * ({@code preflight::reduce_for_myers}), the divide-and-conquer Myers search
 * with its cost heuristics, the small-side exact path, the front anchor, and
 * the {@code Compact} + {@code Replace} hooks. With no deadline (the capture
 * path passes none) every deadline check is a no-op, so they are left out.
 * Elements are compared by value only, and similar assigns record ids in
 * first-occurrence order, so its per-process hash keys cannot change the
 * result.
 */
public final class Diff {
    private static final int DISJOINT_FAST_PATH_MIN_LEN = 512;
    private static final long DISJOINT_FAST_PATH_MIN_WORK = 128 * 1024;
    private static final int DISJOINT_FAST_PATH_BOUNDARY_PROBE = 8;
    private static final int CONFUSING_RECORD_SCAN_WINDOW = 100;
    private static final int CONFUSING_RECORD_RATIO = 4;
    private static final int MAX_MATCH_FREQUENCY_THRESHOLD = 1024;
    private static final int NO_MATCH_RECORD_ID = -1;

    private static final int SMALL_SIDE_EXACT_MAX = 64;
    private static final int SMALL_SIDE_EXACT_MIN_LARGE = 512;
    private static final long SMALL_SIDE_EXACT_MAX_WORK = 64_000_000;
    private static final int HEURISTIC_MIN_COST = 256;
    private static final int HEURISTIC_MIN_SNAKE = 20;
    private static final int HEURISTIC_MIN_MAX_COST = 256;
    private static final int HEURISTIC_PROGRESS_FACTOR = 4;

    private Diff() {}

    /** {@code capture_diff_slices(Algorithm::Myers, old, new)}. */
    public static List<DiffOp> capture(int[] old, int[] neu) {
        var capture = new Capture();
        DiffHook d = new Compact(new Replace(capture), old, neu);
        Trimmed trimmed = trim(old, 0, old.length, neu, 0, neu.length);
        Reduced reduced = shouldScan(old, trimmed, neu) ? reduce(old, neu, trimmed) : null;
        if (reduced != null) {
            diffReduced(d, reduced);
        } else {
            diffPretrimmed(d, old, neu, trimmed, true);
        }
        return capture.ops;
    }

    // ---- utils -------------------------------------------------------------------------------

    static int commonPrefixLen(int[] old, int oldStart, int oldEnd,
            int[] neu, int newStart, int newEnd) {
        if (oldStart >= oldEnd || newStart >= newEnd) {
            return 0;
        }
        int max = Math.min(oldEnd - oldStart, newEnd - newStart);
        int n = 0;
        while (n < max && neu[newStart + n] == old[oldStart + n]) {
            n++;
        }
        return n;
    }

    static int commonSuffixLen(int[] old, int oldStart, int oldEnd,
            int[] neu, int newStart, int newEnd) {
        if (oldStart >= oldEnd || newStart >= newEnd) {
            return 0;
        }
        int max = Math.min(oldEnd - oldStart, newEnd - newStart);
        int n = 0;
        while (n < max && neu[newEnd - 1 - n] == old[oldEnd - 1 - n]) {
            n++;
        }
        return n;
    }

    /** {@code usize::isqrt}. */
    private static long isqrt(long v) {
        long r = (long) Math.sqrt((double) v);
        while (r * r > v) {
            r--;
        }
        while ((r + 1) * (r + 1) <= v) {
            r++;
        }
        return r;
    }

    // ---- preflight ---------------------------------------------------------------------------

    /**
     * {@code TrimmedDiffInput}: the ranges with the common prefix and suffix
     * removed.
     */
    private record Trimmed(
            int oldStart,
            int oldEnd,
            int newStart,
            int newEnd,
            int origOldStart,
            int origOldEnd,
            int origNewStart,
            int origNewEnd,
            int prefixLen,
            int suffixLen) {}

    private record Reduced(int[] oldValues, int[] oldIndices, int[] newValues,
                           int[] newIndices, Trimmed trimmed) {}

    private static Trimmed trim(int[] old, int oldStart, int oldEnd,
            int[] neu, int newStart, int newEnd) {
        int prefix = commonPrefixLen(old, oldStart, oldEnd, neu, newStart, newEnd);
        int suffix = commonSuffixLen(old, oldStart + prefix, oldEnd, neu,
                newStart + prefix, newEnd);
        return new Trimmed(
                oldStart + prefix,
                oldEnd - suffix,
                newStart + prefix,
                newEnd - suffix,
                oldStart,
                oldEnd,
                newStart,
                newEnd,
                prefix,
                suffix);
    }

    private static boolean shouldScan(int[] old, Trimmed t, int[] neu) {
        int oldLen = t.oldEnd - t.oldStart;
        int newLen = t.newEnd - t.newStart;
        if (oldLen < DISJOINT_FAST_PATH_MIN_LEN || newLen < DISJOINT_FAST_PATH_MIN_LEN || (long) oldLen * newLen < DISJOINT_FAST_PATH_MIN_WORK) {
            return false;
        }
        if (neu[t.newStart] == old[t.oldStart] || neu[t.newEnd - 1] == old[t.oldEnd - 1]) {
            return false;
        }
        int probeLen = Math.min(Math.min(oldLen, newLen), DISJOINT_FAST_PATH_BOUNDARY_PROBE + 1);
        for (int skip = 1; skip < probeLen; skip++) {
            if (neu[t.newStart + skip] == old[t.oldStart]
                    || neu[t.newStart] == old[t.oldStart + skip]
                    || neu[t.newEnd - 1 - skip] == old[t.oldEnd - 1]
                    || neu[t.newEnd - 1] == old[t.oldEnd - 1 - skip]) {
                return false;
            }
        }
        return true;
    }

    private enum RecordAction {
        DISCARD,
        KEEP,
        INVESTIGATE
    }

    private static RecordAction[] recordActions(int[] ids, int[] oppositeCounts) {
        long limit = Math.clamp(isqrt(ids.length), 1, MAX_MATCH_FREQUENCY_THRESHOLD);
        var actions = new RecordAction[ids.length];
        for (int i = 0; i < ids.length; i++) {
            int id = ids[i];
            if (id == NO_MATCH_RECORD_ID || oppositeCounts[id] == 0) {
                actions[i] = RecordAction.DISCARD;
            } else {
                actions[i] = oppositeCounts[id] < limit ? RecordAction.KEEP : RecordAction.INVESTIGATE;
            }
        }
        return actions;
    }

    /**
     * {@code scan_confusing_run}: {discards, investigates} up to the first
     * keep, within the window.
     */
    private static int[] scanConfusingRun(RecordAction[] actions, int from, int step) {
        int discards = 0;
        int investigates = 0;
        for (int i = from, seen = 0;
             i >= 0 && i < actions.length && seen < CONFUSING_RECORD_SCAN_WINDOW;
             i += step, seen++) {
            RecordAction a = actions[i];
            if (a == RecordAction.DISCARD) {
                discards++;
            } else if (a == RecordAction.INVESTIGATE) {
                investigates++;
            } else {
                break;
            }
        }
        return new int[] {discards, investigates};
    }

    private static boolean discardConfusingRecord(RecordAction[] actions, int index) {
        int[] left = scanConfusingRun(actions, index - 1, -1);
        if (left[0] == 0) {
            return false;
        }
        int[] right = scanConfusingRun(actions, index + 1, 1);
        if (right[0] == 0) {
            return false;
        }
        long discards = left[0] + right[0];
        long investigates = left[1] + right[1] + 1;
        return investigates * CONFUSING_RECORD_RATIO < investigates + discards;
    }

    private static boolean keepRecord(RecordAction[] actions, int index) {
        return switch (actions[index]) {
            case DISCARD -> false;
            case KEEP -> true;
            case INVESTIGATE -> !discardConfusingRecord(actions, index);
        };
    }

    /**
     * {@code reduce_for_myers} after {@code should_scan} passed; null means
     * "trimmed only".
     */
    private static Reduced reduce(int[] old, int[] neu, Trimmed t) {
        Map<Integer, Integer> ids = new HashMap<>();
        var oldValues = new int[t.oldEnd - t.oldStart];
        var newValues = new int[t.newEnd - t.newStart];
        var oldCounts = new ArrayList<Integer>();
        var newCounts = new ArrayList<Integer>();
        for (int i = 0; i < oldValues.length; i++) {
            int id = ids.computeIfAbsent(old[t.oldStart + i],
                    v -> {
                        oldCounts.add(0);
                        newCounts.add(0);
                        return oldCounts.size() - 1;
                    });
            oldCounts.set(id, oldCounts.get(id) + 1);
            oldValues[i] = id;
        }
        for (int i = 0; i < newValues.length; i++) {
            Integer id = ids.get(neu[t.newStart + i]);
            if (id != null) {
                newCounts.set(id, newCounts.get(id) + 1);
                newValues[i] = id;
            } else {
                newValues[i] = NO_MATCH_RECORD_ID;
            }
        }
        RecordAction[] oldActions = recordActions(oldValues,
                newCounts.stream()
                         .mapToInt(Integer::intValue)
                         .toArray());
        var keptOld = new ArrayList<int[]>();
        for (int i = 0; i < oldValues.length; i++) {
            if (keepRecord(oldActions, i)) {
                keptOld.add(new int[] {oldValues[i], t.oldStart + i});
            }
        }
        RecordAction[] newActions = recordActions(newValues,
                oldCounts.stream()
                         .mapToInt(Integer::intValue)
                         .toArray());
        var keptNew = new ArrayList<int[]>();
        for (int i = 0; i < newValues.length; i++) {
            if (keepRecord(newActions, i)) {
                keptNew.add(new int[] {newValues[i], t.newStart + i});
            }
        }
        if (keptOld.size() == oldValues.length && keptNew.size() == newValues.length) {
            return null;
        }
        return new Reduced(
                keptOld.stream()
                       .mapToInt(a -> a[0])
                       .toArray(),
                keptOld.stream()
                       .mapToInt(a -> a[1])
                       .toArray(),
                keptNew.stream()
                       .mapToInt(a -> a[0])
                       .toArray(),
                keptNew.stream()
                       .mapToInt(a -> a[1])
                       .toArray(),
                t);
    }

    /**
     * {@code ReducedDiffHook}: maps equal runs of the reduced sequences back,
     * filling gaps.
     */
    private static final class ReducedHook implements DiffHook {
        private final DiffHook d;
        private final int[] oldIndices;
        private final int[] newIndices;
        private int oldCursor;
        private int newCursor;
        private final int oldEnd;
        private final int newEnd;

        ReducedHook(
                DiffHook d,
                int[] oldIndices,
                int[] newIndices,
                int oldCursor,
                int newCursor,
                int oldEnd,
                int newEnd) {
            this.d = d;
            this.oldIndices = oldIndices;
            this.newIndices = newIndices;
            this.oldCursor = oldCursor;
            this.newCursor = newCursor;
            this.oldEnd = oldEnd;
            this.newEnd = newEnd;
        }

        private void emitGaps(int oldAnchor, int newAnchor) {
            if (oldCursor < oldAnchor) {
                d.delete(oldCursor, oldAnchor - oldCursor, newCursor);
                oldCursor = oldAnchor;
            }
            if (newCursor < newAnchor) {
                d.insert(oldCursor, newCursor, newAnchor - newCursor);
                newCursor = newAnchor;
            }
        }

        @Override
        public void equal(int oldIndex, int newIndex, int len) {
            int offset = 0;
            while (offset < len) {
                int oldAnchor = oldIndices[oldIndex + offset];
                int newAnchor = newIndices[newIndex + offset];
                emitGaps(oldAnchor, newAnchor);
                int run = 1;
                while (offset + run < len && oldIndices[oldIndex + offset + run] == oldAnchor + run && newIndices[newIndex + offset + run] == newAnchor + run) {
                    run++;
                }
                d.equal(oldAnchor, newAnchor, run);
                oldCursor = oldAnchor + run;
                newCursor = newAnchor + run;
                offset += run;
            }
        }

        @Override
        public void delete(int oldIndex, int oldLen, int newIndex) {}

        @Override
        public void insert(int oldIndex, int newIndex, int newLen) {}

        @Override
        public void finish() {
            emitGaps(oldEnd, newEnd);
        }
    }

    private static void diffReduced(DiffHook d, Reduced r) {
        Trimmed t = r.trimmed;
        if (t.prefixLen > 0) {
            d.equal(t.origOldStart, t.origNewStart, t.prefixLen);
        }
        var hook = new ReducedHook(d, r.oldIndices, r.newIndices, t.oldStart, t.newStart, t.oldEnd,
                t.newEnd);
        Trimmed inner = trim(r.oldValues, 0, r.oldValues.length, r.newValues, 0, r.newValues.length);
        diffPretrimmed(hook, r.oldValues, r.newValues, inner, true);
        if (t.suffixLen > 0) {
            d.equal(t.origOldEnd - t.suffixLen, t.origNewEnd - t.suffixLen, t.suffixLen);
        }
        d.finish();
    }

    // ---- Myers -------------------------------------------------------------------------------

    /**
     * {@code V}: furthest-reaching x per diagonal k, indexed from {@code
     * -offset}.
     */
    private static final class V {
        final int offset;
        final int[] v;

        V(int maxD) {
            offset = maxD;
            v = new int[2 * maxD];
        }

        int get(long k) {
            return v[(int) (k + offset)];
        }

        void set(long k, int x) {
            v[(int) (k + offset)] = x;
        }
    }

    private static int maxD(int len1, int len2) {
        return (int) (((long) len1 + len2 + 1) / 2 + 1);
    }

    private static void diffPretrimmed(DiffHook d, int[] old, int[] neu,
            Trimmed t, boolean heuristic) {
        if (t.prefixLen > 0) {
            d.equal(t.origOldStart, t.origNewStart, t.prefixLen);
        }
        boolean oldEmpty = t.oldStart >= t.oldEnd;
        boolean newEmpty = t.newStart >= t.newEnd;
        if (oldEmpty && newEmpty) {
            // Nothing to emit.
        } else if (oldEmpty) {
            d.insert(t.oldStart, t.newStart, t.newEnd - t.newStart);
        } else if (newEmpty) {
            d.delete(t.oldStart, t.oldEnd - t.oldStart, t.newStart);
        } else {
            int maxD = maxD(t.oldEnd - t.oldStart, t.newEnd - t.newStart);
            conquer(
                    d,
                    old,
                    t.oldStart,
                    t.oldEnd,
                    neu,
                    t.newStart,
                    t.newEnd,
                    new V(maxD),
                    new V(maxD),
                    heuristic);
        }
        if (t.suffixLen > 0) {
            d.equal(t.origOldEnd - t.suffixLen, t.origNewEnd - t.suffixLen, t.suffixLen);
        }
        d.finish();
    }

    private static void conquer(
            DiffHook d,
            int[] old,
            int oldStart,
            int oldEnd,
            int[] neu,
            int newStart,
            int newEnd,
            V vf,
            V vb,
            boolean heuristic) {
        int prefix = commonPrefixLen(old, oldStart, oldEnd, neu, newStart, newEnd);
        if (prefix > 0) {
            d.equal(oldStart, newStart, prefix);
        }
        oldStart += prefix;
        newStart += prefix;
        int suffix = commonSuffixLen(old, oldStart, oldEnd, neu, newStart, newEnd);
        int suffixOld = oldEnd - suffix;
        int suffixNew = newEnd - suffix;
        oldEnd -= suffix;
        newEnd -= suffix;

        int[] range = {oldStart, newStart};
        while (range[0] < oldEnd && range[1] < newEnd) {
            int oldBefore = range[0];
            int newBefore = range[1];
            tryEmitFrontAnchor(d, old, range, oldEnd, neu, newEnd);
            if (range[0] == oldBefore && range[1] == newBefore) {
                break;
            }
        }
        oldStart = range[0];
        newStart = range[1];

        if (oldStart >= oldEnd && newStart >= newEnd) {
            // Nothing to emit.
        } else if (newStart >= newEnd) {
            d.delete(oldStart, oldEnd - oldStart, newStart);
        } else if (oldStart >= oldEnd) {
            d.insert(oldStart, newStart, newEnd - newStart);
        } else if (maybeEmitSmallSideExact(d, old, oldStart, oldEnd, neu, newStart,
                newEnd)) {
            // Emitted.
        } else {
            Split split = findMiddleSnake(old, oldStart, oldEnd, neu, newStart, newEnd,
                    vf, vb, heuristic);
            if (split != null) {
                conquer(d, old, oldStart, split.oldIndex, neu, newStart,
                        split.newIndex, vf, vb, split.leftHeuristic);
                conquer(d, old, split.oldIndex, oldEnd, neu, split.newIndex,
                        newEnd, vf, vb, split.rightHeuristic);
            } else {
                d.delete(oldStart, oldEnd - oldStart, newStart);
                d.insert(oldStart, newStart, newEnd - newStart);
            }
        }
        if (suffix > 0) {
            d.equal(suffixOld, suffixNew, suffix);
        }
    }

    /**
     * {@code try_emit_front_anchor}; {@code range} holds the mutable {old
     * start, new start}.
     */
    private static void tryEmitFrontAnchor(DiffHook d, int[] old, int[] range,
            int oldEnd, int[] neu, int newEnd) {
        final int maxSkip = 4;
        final int minAnchorCommon = 96;
        int oldStart = range[0];
        int newStart = range[1];
        int oldLen = oldEnd - oldStart;
        int newLen = newEnd - newStart;
        if (oldLen <= minAnchorCommon || newLen <= minAnchorCommon) {
            return;
        }
        int small = Math.min(oldLen, newLen);
        int large = Math.max(oldLen, newLen);
        if (large < 2L * small) {
            return;
        }
        int maxOldSkip = Math.min(oldLen - 1, maxSkip);
        int maxNewSkip = Math.min(newLen - 1, maxSkip);
        boolean preferInsert = newLen > oldLen;
        boolean preferDelete = oldLen > newLen;
        int[] best = null;
        search:
        for (int oldSkip = 0; oldSkip <= maxOldSkip; oldSkip++) {
            for (int newSkip = 0; newSkip <= maxNewSkip; newSkip++) {
                if ((oldSkip == 0 && newSkip == 0)
                        || (oldSkip != 0 && newSkip != 0)) {
                    continue;
                }
                if ((preferInsert && oldSkip != 0) || (preferDelete && newSkip != 0)) {
                    continue;
                }
                if (neu[newStart + newSkip] != old[oldStart + oldSkip]) {
                    continue;
                }
                int common = commonPrefixLenAt(old, oldStart + oldSkip, oldEnd, neu,
                        newStart + newSkip, newEnd);
                if (common >= minAnchorCommon) {
                    if (common >= minAnchorCommon * 8) {
                        best = new int[] {oldSkip, newSkip, common};
                        break search;
                    }
                    if (best == null || anchorBetter(common, oldSkip, newSkip, best)) {
                        best = new int[] {oldSkip, newSkip, common};
                    }
                }
            }
        }
        if (best == null) {
            return;
        }
        int oldSkip = best[0];
        int newSkip = best[1];
        int common = best[2];
        if (oldSkip == 0 && newSkip != 0) {
            d.insert(oldStart, newStart, newSkip);
        } else if (newSkip == 0 && oldSkip != 0) {
            d.delete(oldStart, oldSkip, newStart);
        } else if (oldSkip != 0) {
            d.replace(oldStart, oldSkip, newStart, newSkip);
        }
        d.equal(oldStart + oldSkip, newStart + newSkip, common);
        range[0] = oldStart + oldSkip + common;
        range[1] = newStart + newSkip + common;
    }

    /** {@code (common, Reverse(span), old_skip, new_skip) > best} in tuple order. */
    private static boolean anchorBetter(int common, int oldSkip, int newSkip,
            int[] best) {
        if (common != best[2]) {
            return common > best[2];
        }
        int span = Math.max(oldSkip, newSkip);
        int bestSpan = Math.max(best[0], best[1]);
        if (span != bestSpan) {
            return span < bestSpan;
        }
        if (oldSkip != best[0]) {
            return oldSkip > best[0];
        }
        return newSkip > best[1];
    }

    private static int commonPrefixLenAt(int[] old, int oldStart, int oldEnd,
            int[] neu, int newStart, int newEnd) {
        int max = Math.min(oldEnd - oldStart, newEnd - newStart);
        int n = 0;
        while (n < max && neu[newStart + n] == old[oldStart + n]) {
            n++;
        }
        return n;
    }

    private static int commonSuffixLenAt(int[] old, int oldStart, int oldEnd,
            int[] neu, int newStart, int newEnd) {
        int max = Math.min(oldEnd - oldStart, newEnd - newStart);
        int n = 0;
        while (n < max && neu[newEnd - 1 - n] == old[oldEnd - 1 - n]) {
            n++;
        }
        return n;
    }

    private static boolean maybeEmitSmallSideExact(
            DiffHook d,
            int[] old,
            int oldStart,
            int oldEnd,
            int[] neu,
            int newStart,
            int newEnd) {
        int oldLen = oldEnd - oldStart;
        int newLen = newEnd - newStart;
        int small = Math.min(oldLen, newLen);
        int large = Math.max(oldLen, newLen);
        long work = (long) oldLen * newLen;
        if (small == 0
                || small > SMALL_SIDE_EXACT_MAX
                || large < SMALL_SIDE_EXACT_MIN_LARGE
                || work > SMALL_SIDE_EXACT_MAX_WORK) {
            return false;
        }
        if (oldLen <= newLen) {
            emitSmallOldExact(d, old, oldStart, oldLen, neu, newStart,
                    newLen);
        } else {
            emitSmallNewExact(d, old, oldStart, oldLen, neu, newStart,
                    newLen);
        }
        return true;
    }

    /**
     * {@code emit_small_old_exact}: an LCS table with rows over old (the small
     * side).
     */
    private static void emitSmallOldExact(
            DiffHook d,
            int[] old,
            int os,
            int n,
            int[] neu,
            int ns,
            int m) {
        int width = m + 1;
        var dp = new byte[(n + 1) * width];
        for (int i = n - 1; i >= 0; i--) {
            int row = i * width;
            int next = (i + 1) * width;
            for (int j = m - 1; j >= 0; j--) {
                dp[row + j] = neu[ns + j] == old[os + i]
                        ? (byte) (dp[next + j + 1] + 1)
                        : (byte) Math.max(dp[next + j], dp[row + j + 1]);
            }
        }
        int i = 0;
        int j = 0;
        while (i < n && j < m) {
            int row = i * width;
            if (neu[ns + j] == old[os + i] && dp[row + j] == dp[(i + 1) * width + j + 1] + 1) {
                int si = i;
                int sj = j;
                while (i < n
                        && j < m
                        && neu[ns + j] == old[os + i]
                        && dp[i * width + j] == dp[(i + 1) * width + j + 1] + 1) {
                    i++;
                    j++;
                }
                d.equal(os + si, ns + sj, i - si);
            } else if (dp[(i + 1) * width + j] >= dp[row + j + 1]) {
                int si = i;
                int newIdx = ns + j;
                while (i < n) {
                    if (j >= m) {
                        i = n;
                        break;
                    }
                    int r = i * width;
                    if (neu[ns + j] == old[os + i] && dp[r + j] == dp[(i + 1) * width + j + 1] + 1) {
                        break;
                    }
                    if (dp[(i + 1) * width + j] >= dp[r + j + 1]) {
                        i++;
                    } else {
                        break;
                    }
                }
                d.delete(os + si, i - si, newIdx);
            } else {
                int sj = j;
                int oldIdx = os + i;
                while (j < m) {
                    if (i >= n) {
                        j = m;
                        break;
                    }
                    int r = i * width;
                    if (neu[ns + j] == old[os + i] && dp[r + j] == dp[(i + 1) * width + j + 1] + 1) {
                        break;
                    }
                    if (dp[(i + 1) * width + j] < dp[r + j + 1]) {
                        j++;
                    } else {
                        break;
                    }
                }
                d.insert(oldIdx, ns + sj, j - sj);
            }
        }
        if (i < n) {
            d.delete(os + i, n - i, ns + j);
        }
        if (j < m) {
            d.insert(os + i, ns + j, m - j);
        }
    }

    /**
     * {@code emit_small_new_exact}: rows over new (the small side); i walks
     * new, j walks old.
     */
    private static void emitSmallNewExact(
            DiffHook d,
            int[] old,
            int os,
            int n,
            int[] neu,
            int ns,
            int m) {
        int width = n + 1;
        var dp = new byte[(m + 1) * width];
        for (int i = m - 1; i >= 0; i--) {
            int row = i * width;
            int next = (i + 1) * width;
            for (int j = n - 1; j >= 0; j--) {
                dp[row + j] = neu[ns + i] == old[os + j]
                        ? (byte) (dp[next + j + 1] + 1)
                        : (byte) Math.max(dp[next + j], dp[row + j + 1]);
            }
        }
        int i = 0;
        int j = 0;
        while (i < m && j < n) {
            int row = i * width;
            if (neu[ns + i] == old[os + j] && dp[row + j] == dp[(i + 1) * width + j + 1] + 1) {
                int si = i;
                int sj = j;
                while (i < m
                        && j < n
                        && neu[ns + i] == old[os + j]
                        && dp[i * width + j] == dp[(i + 1) * width + j + 1] + 1) {
                    i++;
                    j++;
                }
                d.equal(os + sj, ns + si, j - sj);
            } else if (dp[(i + 1) * width + j] >= dp[row + j + 1]) {
                int si = i;
                int oldIdx = os + j;
                while (i < m) {
                    if (j >= n) {
                        i = m;
                        break;
                    }
                    int r = i * width;
                    if (neu[ns + i] == old[os + j] && dp[r + j] == dp[(i + 1) * width + j + 1] + 1) {
                        break;
                    }
                    if (dp[(i + 1) * width + j] >= dp[r + j + 1]) {
                        i++;
                    } else {
                        break;
                    }
                }
                d.insert(oldIdx, ns + si, i - si);
            } else {
                int sj = j;
                int newIdx = ns + i;
                while (j < n) {
                    if (i >= m) {
                        j = n;
                        break;
                    }
                    int r = i * width;
                    if (neu[ns + i] == old[os + j] && dp[r + j] == dp[(i + 1) * width + j + 1] + 1) {
                        break;
                    }
                    if (dp[(i + 1) * width + j] < dp[r + j + 1]) {
                        j++;
                    } else {
                        break;
                    }
                }
                d.delete(os + sj, j - sj, newIdx);
            }
        }
        if (j < n) {
            d.delete(os + j, n - j, ns + i);
        }
        if (i < m) {
            d.insert(os + j, ns + i, m - i);
        }
    }

    /**
     * A split point plus whether each half keeps the heuristics ({@code
     * MyersMode}).
     */
    private record Split(int oldIndex, int newIndex, boolean leftHeuristic,
                         boolean rightHeuristic) {}

    /** {@code HeuristicSplit}; {@code forward} is the split direction. */
    private record Candidate(long oldIndex, long newIndex, long progress,
            boolean forward) {}

    private static Candidate better(Candidate best, Candidate candidate) {
        return best == null || candidate.progress > best.progress
                ? candidate
                : best;
    }

    private static Split heuristicSplit(Candidate c, int oldStart, int newStart) {
        return new Split((int) (oldStart + c.oldIndex), (int) (newStart + c.newIndex), !c.forward,
                c.forward);
    }

    private static boolean isInteriorSplit(long oldIndex, long newIndex, long oldLen,
            long newLen) {
        return oldIndex <= oldLen
                && newIndex <= newLen
                && (oldIndex != 0 || newIndex != 0)
                && (oldIndex != oldLen || newIndex != newLen);
    }

    /** {@code clamp_diagonal_point}: {old, new} on diagonal k nearest x, or null. */
    private static long[] clampDiagonalPoint(long x, long k, long n,
            long m) {
        if (k < 0 && -k > m) {
            return null;
        }
        long minOld = Math.max(k, 0);
        long maxOld = k >= 0 ? Math.min(n, m + k) : Math.min(n, Math.max(0, m - (-k)));
        if (minOld > maxOld) {
            return null;
        }
        long oldIndex = Math.clamp(x, minOld, maxOld);
        return new long[] {oldIndex, oldIndex - k};
    }

    /**
     * {@code find_middle_snake}. Rust computes y as {@code (x - k) as usize},
     * so a negative y wraps to a huge value; here y is a signed long and every
     * unsigned {@code y < m} test is {@code y >= 0 && y < m}, which gives the
     * same branches.
     */
    private static Split findMiddleSnake(
            int[] old,
            int oldStart,
            int oldEnd,
            int[] neu,
            int newStart,
            int newEnd,
            V vf,
            V vb,
            boolean heuristic) {
        long n = oldEnd - oldStart;
        long m = newEnd - newStart;
        long delta = n - m;
        boolean odd = (delta & 1) == 1;
        vf.set(1, 0);
        vb.set(1, 0);
        int dMax = maxD((int) n, (int) m);
        long maxCost = heuristic ? Math.max(isqrt(n + m), HEURISTIC_MIN_MAX_COST) : Long.MAX_VALUE;
        for (long d = 0; d < dMax; d++) {
            Candidate good = null;
            Candidate forward = null;
            Candidate backward = null;
            boolean trackLimit = heuristic && d >= maxCost;
            boolean trackGood = heuristic && d > HEURISTIC_MIN_COST;
            for (long k = d; k >= -d; k -= 2) {
                long x = (k == -d || (k != d && vf.get(k - 1) < vf.get(k + 1)))
                        ? vf.get(k + 1)
                        : vf.get(k - 1) + 1;
                long y = x - k;
                long x0 = x;
                long y0 = y;
                if (x < n && y >= 0 && y < m) {
                    x += commonPrefixLenAt(old, (int) (oldStart + x), oldEnd, neu,
                            (int) (newStart + y), newEnd);
                }
                long snake = x - x0;
                vf.set(k, (int) x);
                if (odd && Math.abs(k - delta) <= d - 1 && vf.get(k) + (long) vb.get(-(k - delta)) >= n) {
                    return new Split((int) (x0 + oldStart), (int) (y0 + newStart), false, false);
                }
                if (trackLimit) {
                    long[] p = clampDiagonalPoint(x, k, n, m);
                    if (p != null && isInteriorSplit(p[0], p[1], n, m)) {
                        forward = better(forward, new Candidate(p[0], p[1], p[0] + p[1], true));
                    }
                }
                if (trackGood
                        && snake >= HEURISTIC_MIN_SNAKE
                        && x < n
                        && y >= 0
                        && y < m) {
                    long useful = Math.max(0, x + y - Math.abs(k));
                    if (useful > HEURISTIC_PROGRESS_FACTOR * d && isInteriorSplit(x0, y0, n, m)) {
                        good = better(good, new Candidate(x0, y0, useful, true));
                    }
                }
            }
            for (long k = d; k >= -d; k -= 2) {
                long x = (k == -d || (k != d && vb.get(k - 1) < vb.get(k + 1)))
                        ? vb.get(k + 1)
                        : vb.get(k - 1) + 1;
                long y = x - k;
                long x0 = x;
                if (x < n && y >= 0 && y < m) {
                    int advance = commonSuffixLenAt(old, oldStart, (int) (oldStart + n - x), neu, newStart,
                            (int) (newStart + m - y));
                    x += advance;
                    y += advance;
                }
                long snake = x - x0;
                vb.set(k, (int) x);
                if (!odd && Math.abs(k - delta) <= d && vb.get(k) + (long) vf.get(-(k - delta)) >= n) {
                    return new Split((int) (n - x + oldStart), (int) (m - y + newStart), false, false);
                }
                if (trackLimit) {
                    long[] p = clampDiagonalPoint(x, k, n, m);
                    if (p != null) {
                        long splitOld = n - p[0];
                        long splitNew = m - p[1];
                        if (isInteriorSplit(splitOld, splitNew, n, m)) {
                            backward = better(backward, new Candidate(splitOld, splitNew, p[0] + p[1], false));
                        }
                    }
                }
                if (trackGood
                        && snake >= HEURISTIC_MIN_SNAKE
                        && x <= n
                        && y >= 0
                        && y <= m) {
                    long splitOld = n - x;
                    long splitNew = m - y;
                    long useful = Math.max(0, x + y - Math.abs(k));
                    if (splitOld > 0 && splitNew > 0 && useful > HEURISTIC_PROGRESS_FACTOR * d) {
                        good = better(good, new Candidate(splitOld, splitNew, useful, false));
                    }
                }
            }
            if (good != null) {
                return heuristicSplit(good, oldStart, newStart);
            }
            if (d >= maxCost) {
                Candidate split;
                if (forward != null && backward != null) {
                    split = forward.progress > backward.progress ? forward : backward;
                } else if (forward != null) {
                    split = forward;
                } else if (backward != null) {
                    split = backward;
                } else {
                    break;
                }
                return heuristicSplit(split, oldStart, newStart);
            }
        }
        return null;
    }
}
