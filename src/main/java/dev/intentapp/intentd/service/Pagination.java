package dev.intentapp.intentd.service;

import java.util.List;
import java.util.Map;

/**
 * intentd's {@code pagination.rs} windows over an ordered list (oldest at
 * index 0): newest-first pages continued by {@code {b: start}}, forward pages
 * by {@code {f: end}}, a window centred on an index, and byte-budget trims.
 * Tokens are unpadded base64 of the cursor JSON.
 */
final class Pagination {
    private Pagination() {}

    static final int DEFAULT_PAGE_LIMIT = 50;
    static final int MAX_PAGE_LIMIT = 200;

    /** {@code clamp_limit}. */
    static int clampLimit(Long limit) {
        return limit == null ? DEFAULT_PAGE_LIMIT : (int) Math.clamp(limit, 1, MAX_PAGE_LIMIT);
    }

    private static String token(String key, long value) {
        return TerminalText.encodeToken(Map.of(key, value));
    }

    private static Long cursor(String token, String key) {
        return token != null
                        && TerminalText.decodeToken(token) instanceof Map<?, ?> m
                        && m.get(key) instanceof Long v
                        && v >= 0
                ? v
                : null;
    }

    /** A page {@code [start, end)} with its continuation tokens (null when none). */
    record Window(int start, int end, String nextToken,
                  String prevToken) {}

    /** {@code page_window}: the newest page ending at the token's boundary. */
    static Window pageWindow(int len, Long limit, String token) {
        int lim = clampLimit(limit);
        Long b = cursor(token, "b");
        int end = b == null ? len : (int) Math.min(b, len);
        int start = Math.max(0, end - lim);
        return new Window(start, end,
                start > 0 ? token("b", start) : null, null);
    }

    private static Window seek(int len, int start, int end) {
        return new Window(
                start,
                end,
                start > 0 ? token("b", start) : null,
                end < len ? token("f", end) : null);
    }

    /** {@code page_window_around}: a page centred on {@code index}. */
    static Window pageWindowAround(int len, Long limit, int index) {
        int lim = clampLimit(limit);
        int start = Math.max(0, Math.min(index, len) - lim / 2);
        int end = Math.min(start + lim, len);
        start = Math.max(0, end - lim);
        return seek(len, start, end);
    }

    /**
     * {@code forward_page_window}: the page after a {@code {f: end}} token;
     * null for another token.
     */
    static Window forwardPageWindow(int len, Long limit, String token) {
        Long f = cursor(token, "f");
        if (f == null) {
            return null;
        }
        int lim = clampLimit(limit);
        int start = (int) Math.min(f, len);
        int end = Math.min(start + lim, len);
        return seek(len, start, end);
    }

    /**
     * {@code BudgetAnchor}: keep the newest rows, the oldest, or those around a
     * target.
     */
    sealed interface Anchor permits Newest, Oldest, Target {}

    record Newest() implements Anchor {}

    record Oldest() implements Anchor {}

    record Target(int pos) implements Anchor {}

    /**
     * {@code budget_page}: the rows {@code [lo, hi)} kept within {@code budget}
     * bytes (the anchor row always).
     */
    static int[] budgetPage(List<Integer> sizes, Anchor anchor, long budget) {
        int n = sizes.size();
        if (n == 0) {
            return new int[] {0, 0};
        }
        switch (anchor) {
            case Newest x -> {
                int lo = n;
                long total = 0;
                while (lo > 0) {
                    long s = sizes.get(lo - 1);
                    if (lo != n && total + s > budget) {
                        break;
                    }
                    total += s;
                    lo--;
                }
                return new int[] {lo, n};
            }
            case Oldest x -> {
                int hi = 0;
                long total = 0;
                while (hi < n) {
                    long s = sizes.get(hi);
                    if (hi != 0 && total + s > budget) {
                        break;
                    }
                    total += s;
                    hi++;
                }
                return new int[] {0, hi};
            }
            case Target t -> {
                int pos = Math.min(t.pos(), n - 1);
                int lo = pos;
                int hi = pos + 1;
                long total = sizes.get(pos);
                boolean older = lo > 0;
                boolean newer = hi < n;
                while (older || newer) {
                    if (older) {
                        long s = sizes.get(lo - 1);
                        if (total + s <= budget) {
                            total += s;
                            lo--;
                            older = lo > 0;
                        } else {
                            older = false;
                        }
                    }
                    if (newer) {
                        long s = sizes.get(hi);
                        if (total + s <= budget) {
                            total += s;
                            hi++;
                            newer = hi < n;
                        } else {
                            newer = false;
                        }
                    }
                }
                return new int[] {lo, hi};
            }
        }
    }

    /** {@code remint_backward_token}. */
    static String remintBackward(int start) {
        return start > 0 ? token("b", start) : null;
    }

    /** {@code remint_forward_token}. */
    static String remintForward(int end, int len) {
        return end < len ? token("f", end) : null;
    }
}
