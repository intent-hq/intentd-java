package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * Catalog list pages for {@code specialist.list}, {@code rules.list} and
 * {@code skill.list} (intentd {@code router/catalog_lists.rs}, PROTOCOL §5.11):
 * at most 500 rows and 480,000 serialized bytes per page, continued by a
 * plain-JSON {@code nextToken} scoped to one method and resource.
 */
final class CatalogPage {
    private CatalogPage() {}

    static final int MAX_ROWS = 500;
    static final int PAGE_BYTES = 480_000;

    record Page(List<Object> rows, String nextToken) {}

    /** Whether {@code limit} or {@code nextToken} is present and not null. */
    static boolean pagingRequested(Map<String, Object> params) {
        return params.get("limit") != null || params.get("nextToken") != null;
    }

    static String encodeToken(String scope, long offset) {
        var m = new LinkedHashMap<String, Object>();
        m.put("version", 1L);
        m.put("scope", scope);
        m.put("offset", offset);
        return Json.write(m);
    }

    /** {@code decode_token}: absent (or not a string) → 0. */
    static long decodeToken(Map<String, Object> params, String scope) {
        if (!(params.get("nextToken") instanceof String raw)) {
            return 0;
        }
        var invalid = RpcException.invalidParams("invalid or mismatched nextToken for " + scope);
        Object cursor;
        try {
            cursor = Json.parse(raw);
        } catch (ParseException e) {
            throw invalid;
        }
        if (!(cursor instanceof Map<?, ?> m)
                || !(m.get("version") instanceof Long v && v == 1)
                || !scope.equals(m.get("scope"))
                || !(m.get("offset") instanceof Long o && o >= 0)) {
            throw invalid;
        }
        return (Long) m.get("offset");
    }

    /**
     * {@code opt_int}: an integer, or a float truncated (saturating) toward
     * zero; else null.
     */
    static Long optInt(Map<String, Object> params, String name) {
        return switch (params.get(name)) {
            case Long l -> l;
            case Double d -> (long) d.doubleValue();
            case null, default -> null;
        };
    }

    static int serializedLen(Object value) {
        return Json.write(value).getBytes(StandardCharsets.UTF_8).length;
    }

    /** Bytes left for rows once {@code envelope} (with empty rows) is counted. */
    static int rowBudget(Object envelope) {
        return Math.max(0, PAGE_BYTES - serializedLen(envelope));
    }

    /**
     * Rows by count ({@code limit} clamped into 1..500) and by bytes; every
     * page holds at least one row, and a row over the budget is slimmed first.
     */
    static Page pageRows(List<Object> rows, Map<String, Object> params, String scope,
                         int rowBudget, Consumer<Map<String, Object>> slim) {
        long start = decodeToken(params, scope);
        Long rawLimit = optInt(params, "limit");
        long limit = Math.clamp(rawLimit == null ? MAX_ROWS : rawLimit, 1, MAX_ROWS);
        int len = rows.size();
        int from = (int) Math.min(start, len);
        long used = 0;
        var page = new ArrayList<Object>();
        for (int i = from;
             i < len && page.size() < limit;
             i++) {
            Object row = rows.get(i);
            int size = serializedLen(row);
            if (size > rowBudget && row instanceof Map<?, ?> m) {
                @SuppressWarnings("unchecked")
                var map = (Map<String, Object>) m;
                slim.accept(map);
                size = serializedLen(row);
            }
            if (!page.isEmpty() && used + size + 1 > rowBudget) {
                break;
            }
            used += size + 1;
            page.add(row);
        }
        int end = from + page.size();
        return new Page(page, end < len ? encodeToken(scope, end) : null);
    }

    /**
     * {@code omit_body}: replace a text field with {@code <field>Omitted} and
     * {@code <field>Bytes}. serde_json's {@code remove} with preserve_order is
     * a swap-remove: the last key takes the removed key's place.
     */
    static void omitBody(Map<String, Object> row, String field) {
        if (!row.containsKey(field)) {
            return;
        }
        Object body = row.get(field);
        swapRemove(row, field);
        row.put(field + "Omitted", true);
        row.put(field + "Bytes",
                body instanceof String s ? (long) s.getBytes(StandardCharsets.UTF_8).length : 0L);
    }

    /** IndexMap's {@code swap_remove} on an insertion-ordered map. */
    static void swapRemove(Map<String, Object> map, String key) {
        var keys = new ArrayList<>(map.keySet());
        int at = keys.indexOf(key);
        if (at < 0) {
            return;
        }
        var copy = new LinkedHashMap<>(map);
        String last = keys.getLast();
        map.clear();
        for (String k : keys) {
            if (k.equals(key)) {
                if (!last.equals(key)) {
                    map.put(last, copy.get(last));
                }
            } else if (!k.equals(last) || last.equals(key)) {
                map.put(k, copy.get(k));
            }
        }
    }
}
