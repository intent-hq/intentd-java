package dev.intentapp.intentd.service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Human authorship in workspace transfers ({@code
 * intent-store/transfer_authorship.rs}): on export every human-authored
 * user message and queued message without a historical author gains a
 * {@code humanAuthor} snapshot of its principal (or the workspace's
 * author), so the target can show who wrote it without the source's
 * principal ids.
 */
final class TransferAuthorship {
    static final String HUMAN_AUTHOR_KEY = "humanAuthor";

    private TransferAuthorship() {}

    private static Object decode(Object v) {
        if (v == null) {
            return null;
        }
        if (v instanceof String raw) {
            try {
                return Json.parse(raw);
            } catch (RuntimeException e) {
                throw RpcException.internal("invalid exported attribution metadata: " + e.getMessage());
            }
        }
        throw RpcException.internal("exported JSON column is not text");
    }

    /** {@code metadata}: [candidate?, value] or null when unrelated. */
    private static Object[] metadata(String table, Map<String, Object> row) {
        if (table.equals("agent_message") && "user".equals(row.get("role"))) {
            return new Object[] {decode(row.get("metadata"))};
        }
        if (table.equals("agent_queue")) {
            Object payload = decode(row.get("payload"));
            return new Object[] {payload instanceof Map<?, ?> m ? m.get("messageMetadata") : null};
        }
        return null;
    }

    static String liftFromPrincipalId(Object metadata) {
        return metadata instanceof Map<?, ?> m && m.get("fromPrincipalId") instanceof String s && !s.isEmpty()
                ? s
                : null;
    }

    static boolean hasHistoricalAuthor(Object metadata) {
        return metadata instanceof Map<?, ?> m && m.containsKey(HUMAN_AUTHOR_KEY);
    }

    /** {@code is_human_authored_metadata}. */
    static boolean isHumanAuthored(Object metadata) {
        if (liftFromPrincipalId(metadata) != null) {
            return true;
        }
        if (!(metadata instanceof Map<?, ?> obj)) {
            return true;
        }
        if (obj.get("type") instanceof String t) {
            return t.equals("question_answers");
        }
        if (obj.get("fromAgentId") instanceof String a && !a.strip().isEmpty()) {
            return false;
        }
        return !"system".equals(obj.get("source"));
    }

    static boolean needsSnapshot(Object metadata) {
        return !hasHistoricalAuthor(metadata) && (liftFromPrincipalId(metadata) != null || isHumanAuthored(metadata));
    }

    @SuppressWarnings("unchecked")
    private static String fallbackAuthor(List<Object[]> rows) {
        for (Object[] t : rows) {
            if (t[0].equals("workspace")) {
                var list = (List<Map<String, Object>>) t[1];
                if (!list.isEmpty()) {
                    var w = list.getFirst();
                    if (w.get("legacy_author_principal_id") instanceof String s) {
                        return s;
                    }
                    if (w.get("owner_principal_id") instanceof String s) {
                        return s;
                    }
                }
            }
        }
        return null;
    }

    /**
     * {@code capture}: read the principals inside the export transaction and
     * apply the snapshots.
     */
    @SuppressWarnings("unchecked")
    static void capture(Store store, Connection db, List<Object[]> rows) throws SQLException {
        String fallback = fallbackAuthor(rows);
        var ids = new LinkedHashSet<String>();
        for (Object[] t : rows) {
            for (var row : (List<Map<String, Object>>) t[1]) {
                Object[] md = metadata((String) t[0], row);
                if (md != null && needsSnapshot(md[0])) {
                    String id = liftFromPrincipalId(md[0]);
                    if (id == null) {
                        id = fallback;
                    }
                    if (id != null) {
                        ids.add(id);
                    }
                }
            }
        }
        var people = new HashMap<String, Map<String, Object>>();
        var idList = new ArrayList<>(ids);
        for (int i = 0; i < idList.size(); i += 500) {
            var chunk = idList.subList(i,
                    Math.min(idList.size(), i + 500));
            String sql = "SELECT id, github_user_id, login, display_name, avatar_url, identity_provider, instance_host, external_user_id FROM principal WHERE id IN (" + String.join(",", Collections.nCopies(chunk.size(), "?")) + ")";
            for (var r : store.rows(db, sql, chunk.toArray())) {
                people.put((String) r.get("id"), r);
            }
        }
        for (Object[] t : rows) {
            String table = (String) t[0];
            for (var row : (List<Map<String, Object>>) t[1]) {
                Object[] md = metadata(table, row);
                if (md == null || !needsSnapshot(md[0])) {
                    continue;
                }
                String id = liftFromPrincipalId(md[0]);
                if (id == null) {
                    id = fallback;
                }
                var snapshot = snapshot(id, id == null ? null : people.get(id));
                Map<String, Object> value;
                if (md[0] instanceof Map<?, ?> m) {
                    value = (Map<String, Object>) m;
                } else if (md[0] == null) {
                    value = new LinkedHashMap<>();
                } else {
                    value = new LinkedHashMap<>();
                    value.put("humanAuthorOriginalMetadata", md[0]);
                }
                value.put(HUMAN_AUTHOR_KEY, snapshot);
                if (table.equals("agent_message")) {
                    row.put("metadata", Json.write(value));
                } else {
                    Object payload = decode(row.get("payload"));
                    if (payload == null) {
                        payload = new LinkedHashMap<String, Object>();
                    }
                    if (!(payload instanceof Map<?, ?> pm)) {
                        throw RpcException.invalidParams("invalid params: queued payload must be an object");
                    }
                    ((Map<String, Object>) pm).put("messageMetadata", value);
                    row.put("payload", Json.write(pm));
                }
            }
        }
    }

    /** {@code HumanAuthor::from_source}. */
    static Map<String, Object> snapshot(String id, Map<String, Object> person) {
        var m = new LinkedHashMap<String, Object>();
        m.put("login", person == null ? null : person.get("login"));
        m.put("displayName", person == null ? null : person.get("display_name"));
        m.put("avatarUrl", person == null ? null : person.get("avatar_url"));
        if (person != null) {
            Map<String, Object> identity = null;
            if (person.get("identity_provider") instanceof String p && person.get("instance_host") instanceof String h && person.get("external_user_id") instanceof String x) {
                identity = new LinkedHashMap<>();
                identity.put("provider", p);
                identity.put("host", h);
                identity.put("externalUserId", x);
            } else if (person.get("github_user_id") instanceof Number g) {
                identity = new LinkedHashMap<>();
                identity.put("provider", "github");
                identity.put("host", "github.com");
                identity.put("externalUserId", String.valueOf(g.longValue()));
            }
            if (identity != null) {
                m.put("identity", identity);
            }
        }
        if (id != null) {
            m.put("sourcePrincipalId", id);
        }
        return m;
    }

    // ---- import ----------------------------------------------------------------------------

    static RpcException invalid(String message) {
        return RpcException.invalidParams("invalid params: invalid transfer author: " + message);
    }

    /** {@code identity}: exactly provider, host and externalUserId, canonical. */
    static Map<String, Object> identity(Object value) {
        if (!(value instanceof Map<?, ?> o)) {
            throw invalid("identity must be an object");
        }
        if (o.size() != 3
                || !o.containsKey("provider")
                || !o.containsKey("host")
                || !o.containsKey("externalUserId")) {
            throw invalid("identity must contain only provider, host and externalUserId");
        }
        if (!(o.get("provider") instanceof String provider) || !(o.get("host") instanceof String host) || !(o.get("externalUserId") instanceof String ext)) {
            throw invalid("invalid type: identity fields must be strings");
        }
        if (ext.isEmpty() || !ext.strip().equals(ext)) {
            throw invalid("externalUserId must be nonblank");
        }
        boolean canonical = switch (provider) {
            case "github" -> host.equals("github.com");
            case "gitlab" ->
                    !host.isEmpty()
                            && host.equals(host.toLowerCase(Locale.ROOT))
                            && !host.contains("/")
                            && !host.contains(":")
                            && !host.contains("@")
                            && host.chars().allMatch(c ->
                                    c < 0x80
                                            && (Character.isLetterOrDigit(c) || c == '.' || c == '-'));
            default -> false;
        };
        if (!canonical) {
            throw invalid("identity provider/host is not canonical");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("provider", provider);
        out.put("host", host);
        out.put("externalUserId", ext);
        return out;
    }

    static final List<String> AUTHOR_FIELDS = List.of("login", "displayName", "avatarUrl", "identity", "sourcePrincipalId");

    /** {@code snapshot}: a validated historical author. */
    static Map<String, Object> importSnapshot(Object value) {
        if (!(value instanceof Map<?, ?> o)) {
            throw invalid("humanAuthor must be an object");
        }
        for (String key : List.of("login", "displayName", "avatarUrl")) {
            if (!o.containsKey(key) || !(o.get(key) == null || o.get(key) instanceof String)) {
                throw invalid("humanAuthor." + key + " must be a string or null");
            }
        }
        if (o.containsKey("sourcePrincipalId") && !(o.get("sourcePrincipalId") instanceof String id && !id.isEmpty())) {
            throw invalid("sourcePrincipalId must be a nonempty string");
        }
        for (Object k : o.keySet()) {
            if (!AUTHOR_FIELDS.contains(k)) {
                throw invalid("unknown field `" + k + "`, expected one of `login`, `displayName`, `avatarUrl`, `identity`, `sourcePrincipalId`");
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("login", o.get("login"));
        m.put("displayName", o.get("displayName"));
        m.put("avatarUrl", o.get("avatarUrl"));
        if (o.get("identity") != null) {
            m.put("identity", identity(o.get("identity")));
        }
        if (o.get("sourcePrincipalId") != null) {
            m.put("sourcePrincipalId", o.get("sourcePrincipalId"));
        }
        return m;
    }

    static Map<String, Object> defaultAuthor() {
        var m = new LinkedHashMap<String, Object>();
        m.put("login", null);
        m.put("displayName", null);
        m.put("avatarUrl", null);
        return m;
    }

    /** {@code unbind_recovery_sources}: recovery authors lose their principal ids. */
    @SuppressWarnings("unchecked")
    static void unbindRecoverySources(Map<String, Object> object) {
        if (object.containsKey("recoverySources")) {
            if (!(object.get("recoverySources") instanceof List<?> raw)) {
                throw invalid("invalid type: recoverySources must be a sequence");
            }
            var sources = new ArrayList<Map<String, Object>>();
            for (Object o : raw) {
                if (!(o instanceof Map<?, ?> src)
                        || !(src.get("messageId") instanceof String)
                        || !src.containsKey("author")
                        || !(src.get("origin") instanceof String origin)
                        || !(origin.equals("user") || origin.equals("automatic"))) {
                    throw invalid("invalid recovery source");
                }
                Object author = src.get("author");
                if (author != null) {
                    if (!(author instanceof Map<?, ?> am)) {
                        throw invalid("recovery author must be an object or null");
                    }
                    ((Map<String, Object>) am).put("principalId", null);
                }
                var m = new LinkedHashMap<String, Object>();
                m.put("messageId", src.get("messageId"));
                if (src.get("submissionIds") instanceof List<?> ids) {
                    m.put("submissionIds", new ArrayList<>(ids));
                }
                m.put("author", author);
                m.put("origin", origin);
                sources.add(m);
            }
            var result = new ArrayList<Map<String, Object>>();
            for (var source : sources) {
                Map<String, Object> existing = null;
                for (var e : result) {
                    if (!e.get("messageId").equals(source.get("messageId")) || !e.get("origin").equals(source.get("origin"))) {
                        continue;
                    }
                    Object ea = e.get("author") instanceof Map<?, ?> m1 ? m1.get("principalId") : null;
                    Object sa = source.get("author") instanceof Map<?, ?> m2 ? m2.get("principalId") : null;
                    boolean same = ea instanceof String a && sa instanceof String b
                            ? a.equals(b)
                            : Objects.equals(e.get("author"), source.get("author"));
                    if (same) {
                        existing = e;
                        break;
                    }
                }
                if (existing == null) {
                    result.add(source);
                    continue;
                }
                if (existing.get("submissionIds") instanceof List<?> ids && source.get("submissionIds") instanceof List<?> incoming) {
                    var merged = new ArrayList<Object>(ids);
                    for (Object id : incoming) {
                        if (!merged.contains(id)) {
                            merged.add(id);
                        }
                    }
                    existing.put("submissionIds", merged);
                } else {
                    existing.remove("submissionIds");
                }
            }
            object.put("recoverySources", result);
        }
        if (object.get("mergedMessageMetadata") instanceof List<?> contributions) {
            for (Object c : contributions) {
                if (c instanceof Map<?, ?> m) {
                    unbindRecoverySources((Map<String, Object>) m);
                }
            }
        }
    }

    /**
     * {@code metadata} (import): the historical author kept, the local identity
     * grant removed.
     */
    @SuppressWarnings("unchecked")
    static Object importMetadata(Object value, long version, boolean user) {
        boolean human = user
                && (liftFromPrincipalId(value) != null
                        || isHumanAuthored(value)
                        || (version == 2 && value instanceof Map<?, ?> vm && vm.get(HUMAN_AUTHOR_KEY) != null));
        Map<String, Object> object;
        if (value == null) {
            object = new LinkedHashMap<>();
        } else if (value instanceof Map<?, ?> m) {
            object = (Map<String, Object>) m;
        } else if (!human) {
            return value;
        } else {
            object = new LinkedHashMap<>();
            object.put("humanAuthorOriginalMetadata", value);
        }
        unbindRecoverySources(object);
        object.remove("fromPrincipalId");
        Object raw = object.remove(HUMAN_AUTHOR_KEY);
        if (human) {
            object.put(HUMAN_AUTHOR_KEY,
                    version == 2 && raw != null
                            ? importSnapshot(raw)
                            : defaultAuthor());
        }
        return object.isEmpty() ? null : object;
    }

    private static Object decodeImport(Object v) {
        if (v == null) {
            return null;
        }
        if (v instanceof String raw) {
            try {
                return Json.parse(raw);
            } catch (RuntimeException e) {
                throw invalid(e.getMessage());
            }
        }
        throw invalid("JSON column must be text");
    }

    /** {@code prepare_import}. */
    @SuppressWarnings("unchecked")
    static void prepareImport(List<Object[]> rows, long version) {
        for (Object[] t : rows) {
            for (var row : (List<Map<String, Object>>) t[1]) {
                switch ((String) t[0]) {
                    case "agent_message" -> {
                        Object md = importMetadata(decodeImport(row.get("metadata")), version, "user".equals(row.get("role")));
                        row.put("metadata", md == null ? null : Json.write(md));
                    }
                    case "agent_queue" -> {
                        Object payload = decodeImport(row.get("payload"));
                        if (payload == null) {
                            payload = new LinkedHashMap<String, Object>();
                        }
                        if (!(payload instanceof Map<?, ?> pm)) {
                            throw invalid("queued payload must be an object");
                        }
                        var obj = (Map<String, Object>) pm;
                        unbindRecoverySources(obj);
                        Object md = importMetadata(obj.remove("messageMetadata"), version, true);
                        if (md != null) {
                            obj.put("messageMetadata", md);
                        }
                        row.put("payload", Json.write(obj));
                    }
                    case "comment" -> {
                        Object extra = decodeImport(row.get("extra_json"));
                        if (extra == null) {
                            continue;
                        }
                        if (!(extra instanceof Map<?, ?> em)) {
                            throw invalid("comment extras must be an object");
                        }
                        var obj = (Map<String, Object>) em;
                        Object foreign = obj.remove("authorPrincipalId");
                        if (version == 1 || !"user".equals(row.get("author_type"))) {
                            obj.remove("authorIdentity");
                            obj.remove("sourceAuthorPrincipalId");
                        } else {
                            if (obj.containsKey("authorIdentity")) {
                                identity(obj.get("authorIdentity"));
                            }
                            if (foreign instanceof String id) {
                                obj.putIfAbsent("sourceAuthorPrincipalId", id);
                            }
                        }
                        row.put("extra_json", Json.write(obj));
                    }
                    default -> {
                        // Untouched.
                    }
                }
            }
        }
    }
}
