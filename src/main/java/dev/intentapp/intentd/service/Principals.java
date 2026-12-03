package dev.intentapp.intentd.service;

import java.util.LinkedHashMap;
import java.util.Map;

import dev.intentapp.intentd.store.Store;

/**
 * Message authorship (intentd {@code principal_ops::MessageAuthorResolver}):
 * the stamped {@code fromPrincipalId}, else, for metadata that still reads as
 * human-authored, the workspace's legacy author or owner.
 */
final class Principals {
    private Principals() {}

    /** {@code FROM_PRINCIPAL_ID_KEY}. */
    static final String FROM_PRINCIPAL_ID = "fromPrincipalId";

    /** {@code lift_from_principal_id}. */
    static String stampedPrincipal(Map<?, ?> metadata) {
        return metadata != null && metadata.get(FROM_PRINCIPAL_ID) instanceof String s && !s.isEmpty()
                ? s
                : null;
    }

    /** {@code is_human_authored_metadata}. */
    static boolean isHumanAuthored(Object metadata) {
        if (metadata instanceof Map<?, ?> m && stampedPrincipal(m) != null) {
            return true;
        }
        if (!(metadata instanceof Map<?, ?> obj)) {
            return true;
        }
        if (obj.get("type") instanceof String type) {
            return type.equals("question_answers");
        }
        if (obj.get("fromAgentId") instanceof String from && !SkillService.rustTrim(from).isEmpty()) {
            return false;
        }
        return !"system".equals(obj.get("source"));
    }

    /** The {@code author} of a user row with {@code metadata}, or null. */
    static Map<String, Object> author(Store store, String workspaceId,
            Map<?, ?> metadata) {
        String principalId = stampedPrincipal(metadata);
        if (principalId == null) {
            if (!isHumanAuthored(metadata)) {
                return null;
            }
            principalId = workspaceFallback(store, workspaceId);
            if (principalId == null) {
                return null;
            }
        }
        Map<String, Object> p;
        try {
            p = store.principal(principalId);
        } catch (RuntimeException e) {
            p = null;
        }
        var row = new LinkedHashMap<String, Object>();
        row.put("principalId", principalId);
        row.put("login", p == null ? null : p.get("login"));
        row.put("displayName", p == null ? null : p.get("display_name"));
        row.put("avatarUrl", p == null ? null : p.get("avatar_url"));
        var identity = identity(p);
        if (identity != null) {
            row.put("identity", identity);
        }
        return row;
    }

    /**
     * {@code Principal::identity_key}: the stored identity triple, else the
     * github.com identity of {@code github_user_id}.
     */
    static Map<String, Object> identity(Map<String, Object> p) {
        if (p == null) {
            return null;
        }
        var identity = new LinkedHashMap<String, Object>();
        if (p.get("identity_provider") instanceof String provider && p.get("instance_host") instanceof String host && p.get("external_user_id") instanceof String external) {
            identity.put("provider", provider);
            identity.put("host", host);
            identity.put("externalUserId", external);
            return identity;
        }
        if (p.get("github_user_id") instanceof Long gh) {
            identity.put("provider", "github");
            identity.put("host", "github.com");
            identity.put("externalUserId", Long.toString(gh));
            return identity;
        }
        return null;
    }

    /** {@code get_workspace_author_fallback}: the legacy author, else the owner. */
    static String workspaceFallback(Store store, String workspaceId) {
        var rows = store.tx(db -> store.rows(db, "SELECT legacy_author_principal_id, owner_principal_id FROM workspace WHERE id = ?", workspaceId));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        return r.get("legacy_author_principal_id") instanceof String l
                ? l
                : r.get("owner_principal_id") instanceof String o ? o : null;
    }
}
