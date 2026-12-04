package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * {@code proxy_page.rs}: the shared limit/nextToken paging for forge reads,
 * with the reply byte budget that splits an upstream page across tokens.
 */
final class ProxyPage {
    static final long DEFAULT_PAGE_LIMIT = 50;
    static final long MAX_PAGE_LIMIT = 100;
    static final int PAGE_RESULT_BUDGET_BYTES = 480_000;
    static final int PAGE_ITEMS_BUDGET_BYTES = PAGE_RESULT_BUDGET_BYTES - 2_048;
    static final String CONTENT_TRUNCATED_KEY = "contentTruncated";

    final String cursor;
    final int skip;
    final int limit;

    private ProxyPage(String cursor, int skip, int limit) {
        this.cursor = cursor;
        this.skip = skip;
        this.limit = limit;
    }

    /** {@code PageRequest::new}: a token's own limit wins over the param. */
    static ProxyPage request(Long limit, String nextToken) {
        Map<?, ?> token = decode(nextToken);
        String cursor = token != null && token.get("c") instanceof String s
                ? s
                : null;
        int skip = token != null
                        && token.get("s") instanceof Long l
                        && l >= 0
                        && l <= Integer.MAX_VALUE
                ? l.intValue()
                : 0;
        Long tokenLimit = token != null && token.get("n") instanceof Long l
                ? l
                : null;
        long n = tokenLimit != null
                ? tokenLimit
                : limit != null ? limit : DEFAULT_PAGE_LIMIT;
        return new ProxyPage(cursor, skip, (int) Math.clamp(n, 1, MAX_PAGE_LIMIT));
    }

    private static Map<?, ?> decode(String token) {
        if (token == null) {
            return null;
        }
        try {
            if (token.indexOf('=') >= 0) {
                return null;
            }
            byte[] bytes = Base64.getDecoder().decode(token);
            return Json.parse(new String(bytes, StandardCharsets.UTF_8)) instanceof Map<?, ?> m ? m : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code github_ops::decode_next_token}: the {@code c} cursor only. */
    static String decodeCursor(String token) {
        Map<?, ?> m = decode(token);
        return m != null && m.get("c") instanceof String s
                ? s
                : null;
    }

    /** {@code next_token_value}. */
    static String nextToken(String cursor) {
        if (cursor == null) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("c", cursor);
        return encode(m);
    }

    private static String encode(Map<String, Object> m) {
        return Base64.getEncoder()
                .withoutPadding()
                .encodeToString(Json.write(m).getBytes(StandardCharsets.UTF_8));
    }

    record Result(List<Object> items, String nextToken) {}

    /** {@code PageRequest::finish} ({@code budget_page}). */
    Result finish(List<?> items, String upstreamNext) {
        return budget(items, upstreamNext, PAGE_ITEMS_BUDGET_BYTES);
    }

    Result budget(List<?> items, String upstreamNext, int budget) {
        var served = new ArrayList<Object>();
        long used = 2;
        for (int index = skip; index < items.size(); index++) {
            Object item = items.get(index);
            long size = len(item) + (served.isEmpty() ? 0 : 1);
            if (served.isEmpty() && used + size > budget) {
                item = shrinkToFit(item, (int) Math.max(0, budget - used));
                size = len(item);
            } else if (used + size > budget) {
                var m = new LinkedHashMap<String, Object>();
                m.put("c", cursor);
                m.put("s", (long) index);
                m.put("n", (long) limit);
                return new Result(served, encode(m));
            }
            used += size;
            served.add(item);
        }
        return new Result(served, nextToken(upstreamNext));
    }

    static int len(Object v) {
        return Json.write(v).getBytes(StandardCharsets.UTF_8).length;
    }

    @SuppressWarnings("unchecked")
    static Object shrinkToFit(Object item, int budget) {
        if (item instanceof Map<?, ?> m) {
            var copy = new LinkedHashMap<String, Object>((Map<String, Object>) m);
            copy.put(CONTENT_TRUNCATED_KEY, true);
            item = copy;
        }
        if (len(item) <= budget) {
            return item;
        }
        int lo = 0;
        int hi = longest(item);
        while (lo < hi) {
            int mid = lo + (hi - lo + 1) / 2;
            if (len(cap(item, mid)) <= budget) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        return cap(item, lo);
    }

    private static int longest(Object v) {
        return switch (v) {
            case String s -> s.getBytes(StandardCharsets.UTF_8).length;
            case List<?> l ->
                    l.stream()
                     .mapToInt(ProxyPage::longest)
                     .max()
                     .orElse(0);
            case Map<?, ?> m ->
                    m.values()
                     .stream()
                     .mapToInt(ProxyPage::longest)
                     .max()
                     .orElse(0);
            case null, default -> 0;
        };
    }

    private static Object cap(Object v, int cap) {
        return switch (v) {
            case String s -> truncateUtf8(s, cap);
            case List<?> l ->
                    l.stream()
                     .map(x -> cap(x, cap))
                     .toList();
            case Map<?, ?> m -> {
                var out = new LinkedHashMap<Object, Object>();
                m.forEach((k, x) -> out.put(k, cap(x, cap)));
                yield out;
            }
            case null, default -> v;
        };
    }

    /** Truncates to at most {@code cap} UTF-8 bytes on a char boundary. */
    static String truncateUtf8(String s, int cap) {
        int bytes = 0;
        int i = 0;
        while (i < s.length()) {
            int cp = s.codePointAt(i);
            int n = cp < 0x80
                    ? 1
                    : cp < 0x800
                            ? 2
                            : cp < 0x10000 ? 3 : 4;
            if (bytes + n > cap) {
                break;
            }
            bytes += n;
            i += Character.charCount(cp);
        }
        return s.substring(0, i);
    }
}
