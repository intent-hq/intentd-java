package dev.intentapp.intentd.service;

import java.util.LinkedHashMap;

import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * {@code principal.me} (multiplayer): the bound wire principal, else the
 * primary principal, with its host role (owner, member or guest) and the
 * host membership revision.
 */
public final class PrincipalService {
    private final Store store;

    public PrincipalService(Store store) {
        this.store = store;
    }

    public void register(Router router) {
        router.register("principal.me", (p, c) -> me());
    }

    Object me() {
        String bound = Caller.principalId();
        var rows = bound != null ? store.tx(db -> store.rows(db, "SELECT * FROM principal WHERE id = ?", bound)) : store.tx(db -> store.rows(db, "SELECT * FROM principal WHERE is_primary = 1"));
        if (rows.isEmpty()) {
            throw RpcException.notFound("not found: principal " + (bound == null ? "primary" : bound));
        }
        var r = rows.getFirst();
        boolean owner = r.get("is_primary") instanceof Long l && l == 1;
        String id = (String) r.get("id");
        boolean member = !owner && !store.tx(db -> store.rows(db, "SELECT 1 FROM host_member WHERE principal_id = ?", id)).isEmpty();
        var state = store.tx(db -> store.rows(db, "SELECT revision FROM host_membership_state WHERE id = 1"));
        long revision = state.isEmpty() ? 0L : (Long) state.getFirst().get("revision");
        var out = new LinkedHashMap<String, Object>();
        out.put("id", r.get("id"));
        out.put("login", r.get("login"));
        out.put("displayName", r.get("display_name"));
        out.put("avatarUrl", r.get("avatar_url"));
        out.put("isAdministrator", owner);
        out.put("hostRole", owner ? "owner" : member ? "member" : "guest");
        out.put("hostMembershipRevision", revision);
        var identity = Principals.identity(r);
        if (identity != null) {
            out.put("identity", identity);
        }
        out.put("kind", "person");
        return out;
    }
}
