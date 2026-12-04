package dev.intentapp.intentd.service;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitLabAuth.Host;
import dev.intentapp.intentd.service.GitLabAuth.Outcome;
import dev.intentapp.intentd.service.GitLabCheckout.Field;
import dev.intentapp.intentd.store.Store;

/**
 * The owner's GitLab child-git policy ({@code
 * sourceControl.gitlab.childGit.get} / {@code .set}, intentd {@code
 * repository_admission/native_child_git.rs}): per full instance and
 * account, off until chosen; a write must present the current binding
 * (instance, connection scope, revision). While on, child git in agents,
 * terminals and scripts gets the daemon helper for the instance ({@link
 * GitCredential}), which answers {@code oauth2} and the stored token.
 * Refusals are -32003 "Child Git unavailable".
 *
 * <p>Port differences: the connection scope is derived from the instance
 * and the account id ({@code connectionGeneration} 1); the account comes
 * from a {@code GET /user} probe on each read.
 */
final class GitLabChildGit {
    private final Store store;
    private final GitLabAuth gitlab;

    GitLabChildGit(Store store, GitLabAuth gitlab) {
        this.store = store;
        this.gitlab = gitlab;
    }

    static RpcException unavailable() {
        return RpcException.forbidden("Child Git unavailable");
    }

    void register(Router router) {
        router.register("sourceControl.gitlab.childGit.get", (p, c) -> get(p, c));
        router.register("sourceControl.gitlab.childGit.set", (p, c) -> set(p, c));
        GitCredential.gitlabChild = this;
    }

    /** Only the host owner's own connections (the daemon administrator). */
    private static void requireOwner(Connection c) {
        if (c == null || c.principalId() != null) {
            throw unavailable();
        }
    }

    /** {instance, account id, logical host}, or null when not connected. */
    private String[] connection() {
        try {
            String instance = gitlab.checkoutInstance();
            Host host = gitlab.resolve(null, null);
            var probe = gitlab.probe(host);
            if (probe.outcome() != Outcome.CONFIGURED || probe.user() == null) {
                return null;
            }
            return new String[] {instance, Long.toUnsignedString(probe.user().id())};
        } catch (RuntimeException e) {
            return null;
        }
    }

    private Object[] stored(String instance, String account) {
        var r = store.tx(db -> store.rows(db, "SELECT enabled, revision FROM gitlab_child_git_policy WHERE instance = ? AND account_id = ?",
                instance, account));
        if (r.isEmpty()) {
            String revision = UUID.randomUUID().toString();
            store.tx(db -> store.exec(db, "INSERT OR IGNORE INTO gitlab_child_git_policy (instance, account_id, enabled, revision) VALUES (?,?,0,?)",
                    instance, account, revision));
            r = store.tx(db -> store.rows(db, "SELECT enabled, revision FROM gitlab_child_git_policy WHERE instance = ? AND account_id = ?",
                    instance, account));
        }
        return new Object[] {(Long) r.getFirst().get("enabled") == 1, r.getFirst().get("revision")};
    }

    static String connectionId(String instance, String account) {
        try {
            var d = MessageDigest.getInstance("SHA-256");
            d.update((instance + "\n" + account).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of()
                    .formatHex(d.digest())
                    .substring(0, 32);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Map<String, Object> binding(String instance, String account, String revision) {
        var conn = new LinkedHashMap<String, Object>();
        conn.put("connectionId", connectionId(instance, account));
        conn.put("accountId", account);
        conn.put("connectionGeneration", "1");
        var b = new LinkedHashMap<String, Object>();
        b.put("instanceBaseUrl", instance);
        b.put("connection", conn);
        b.put("revision", revision);
        return b;
    }

    private Map<String, Object> policy() {
        String[] c = connection();
        var out = new LinkedHashMap<String, Object>();
        if (c == null) {
            out.put("kind", "unavailable");
            out.put("reason", "disconnected");
            return out;
        }
        Object[] s = stored(c[0], c[1]);
        out.put("kind", "connected");
        out.put("binding", binding(c[0], c[1], (String) s[1]));
        out.put("enabled", s[0]);
        out.put("effective", s[0]);
        return out;
    }

    private Object get(Params p, Connection c) {
        try {
            GitLabCheckout.dto(p.raw());
        } catch (RpcException e) {
            throw RpcException.invalidParams("invalid params: " + e.getMessage());
        }
        requireOwner(c);
        return policy();
    }

    private Object set(Params p, Connection c) {
        Map<String, Object> q;
        try {
            q = GitLabCheckout.dto(p.raw(), new Field("binding", 'o', true), new Field("enabled", 'b', true));
        } catch (RpcException e) {
            throw RpcException.invalidParams("invalid params: " + e.getMessage());
        }
        if (!(q.get("binding") instanceof Map<?, ?> b)
                || !(b.get("connection") instanceof Map<?, ?> conn)
                || b.size() != 3
                || conn.size() != 3
                || !(b.get("instanceBaseUrl") instanceof String)
                || !(b.get("revision") instanceof String)) {
            throw RpcException.invalidParams("invalid params: invalid original policy binding");
        }
        requireOwner(c);
        String[] current = connection();
        if (current == null) {
            throw unavailable();
        }
        Object[] s = stored(current[0], current[1]);
        if (!binding(current[0], current[1], (String) s[1]).equals(b)) {
            throw unavailable();
        }
        boolean enabled = (Boolean) q.get("enabled");
        String revision = UUID.randomUUID().toString();
        store.tx(db -> store.exec(db, "UPDATE gitlab_child_git_policy SET enabled = ?, revision = ? WHERE instance = ? AND account_id = ? AND revision = ?",
                enabled ? 1 : 0, revision, current[0], current[1], s[1]));
        return policy();
    }

    /** The helper key of the configured instance when the policy is on, else null. */
    String helperKey() {
        try {
            String instance = gitlab.checkoutInstance();
            var r = store.tx(db -> store.rows(db, "SELECT 1 FROM gitlab_child_git_policy WHERE instance = ? AND enabled = 1", instance));
            return r.isEmpty() ? null : "credential." + instance + ".helper";
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * The child credential for {@code host}/{@code path} under the enabled
     * instance, else null.
     */
    Map<String, Object> credential(String host, String path) {
        try {
            String instance = gitlab.checkoutInstance();
            var uri = URI.create(instance);
            String authority = uri.getPort() < 0 ? uri.getHost() : uri.getHost() + ":" + uri.getPort();
            String prefix = uri.getRawPath() == null ? "" : uri.getRawPath().replaceAll("^/+|/+$", "");
            if (!authority.equalsIgnoreCase(host) || !prefix.isEmpty() && !(path.equals(prefix) || path.startsWith(prefix + "/"))) {
                return null;
            }
            String[] c = connection();
            if (c == null || !c[0].equals(instance) || !(Boolean) stored(c[0], c[1])[0]) {
                return null;
            }
            String token = gitlab.proofToken(gitlab.resolve(null, null));
            var cred = new LinkedHashMap<String, Object>();
            cred.put("username", "oauth2");
            cred.put("password", token);
            return cred;
        } catch (RuntimeException e) {
            return null;
        }
    }
}
