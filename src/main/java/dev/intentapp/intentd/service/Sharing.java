package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Handler;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitHub.User;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.tls.SelfSignedCert;
import dev.intentapp.intentd.transport.HostAddresses;
import dev.intentapp.intentd.transport.WssController;

/**
 * Multiplayer sharing on the owner side (intentd {@code invite_ops.rs},
 * {@code invite_ops/host.rs}, {@code capability.rs} members, {@code
 * principal_ops.rs} {@code principal.list}): the workspace roster and its
 * guests, workspace invitations (reusable or pinned to a forge account),
 * host membership and pinned host invitations, and the credentialed sharing
 * directory.
 *
 * <p>Invitations are redeemed on the unauthenticated {@code /invite}
 * endpoint ({@link #inviteFrame}): {@code invite.inspect}, {@code
 * invite.challenge}, {@code invite.prove} (the GitHub gist identity proof)
 * and {@code invite.accept} (an issued credential), behind a listener-wide
 * throttle.
 *
 * <p>An issued credential admits a {@code /ws} connection as its principal
 * ({@link #resolveCredential}). Such a connection is default-deny outside
 * intentd's caller allowlists ({@code rpc/access.json}, from {@code
 * catalog.rs} and {@code events.rs}: collaborator methods, plus member
 * methods for host members), sees only the workspaces it may (a guest its
 * memberships, a host member every workspace but Chief), receives only
 * allowlisted events of those workspaces, and is closed 1008 "credential
 * revoked" when its access is revoked.
 *
 * <p>Invitation links are tunnel-only: {@code workspace.invite.create} and
 * {@code host.invite.create} answer {@code tunnel-down} while the Tailcat
 * tunnel is off or down ({@code INTENTD_TEST_INVITE_TC_ADDRESS} is a
 * Java-only test seam that stands in for its address). Port differences: the
 * guest counts are read live instead of from intentd's {@code
 * workspace_sharing_summary} projection. Only GitHub identities are ported:
 * a GitLab pin is {@code invite-pin-unknown} and a GitLab proof {@code
 * github-identity-required}; the owner's GitLab connection does not count
 * as a forge identity. Presence profile updates, reverse-channel device
 * removal and queued-message drops on a removal are not ported. The
 * services' per-method membership checks are approximated by one gate on a
 * call's {@code workspaceId} / {@code agentId} params, and the lists a guest
 * reads ({@code workspace.list}, the {@code workspace} channel) are filtered
 * after paging.
 */
public final class Sharing {
    static final long DEFAULT_INVITE_TTL_SECS = 7L * 24 * 60 * 60;
    static final long MAX_INVITE_TTL_SECS = 30L * 24 * 60 * 60;
    static final String TC_SEAM_ENV = "INTENTD_TEST_INVITE_TC_ADDRESS";
    static final String GITHUB_HOST = "github.com";

    /** {@code INVITE_OPEN} over alias {@code i}, bound with now. */
    static final String INVITE_OPEN = "i.revoked_at IS NULL AND i.expires_at > ? " + "AND ((i.pin_identity_provider IS NULL AND i.pin_github_user_id IS NULL) OR i.redeemed_at IS NULL)";

    private final Store store;
    private final EventBus events;
    private final SettingsService settings;
    private final SecretStore secrets;
    private final SelfSignedCert cert;
    private final WssController wss;

    /**
     * intentd's {@code human_instruction_authority}: joins and removals are
     * serialized.
     */
    final ReentrantLock authority = new ReentrantLock();

    /**
     * The backend's sharing (for permission checks of methods registered
     * elsewhere).
     */
    static volatile Sharing current;

    public Sharing(Store store, EventBus events, SettingsService settings,
                   SecretStore secrets, SelfSignedCert cert, WssController wss) {
        current = this;
        this.store = store;
        this.events = events;
        this.settings = settings;
        this.secrets = secrets;
        this.cert = cert;
        this.wss = wss;
    }

    // ---- domain errors ---------------------------------------------------------------------

    /** intentd's domain {@code Error} kinds this service raises. */
    enum Kind2 {
        INVALID,
        INVALID_INPUT,
        NOT_FOUND,
        INTERNAL,
        UNSUPPORTED,
        FORBIDDEN,
        INVITE,
        HOST_MEMBERSHIP,
        LISTENER_DOWN,
        TUNNEL_DOWN,
        RATE_LIMITED,
        UNVERIFIABLE
    }

    /**
     * A domain error, rendered per call site like intentd's {@code
     * domain_to_rpc} / invite {@code respond}.
     */
    static final class Fail extends RuntimeException {
        final Kind2 kind;
        final String detail;

        Fail(Kind2 kind, String detail) {
            super(detail);
            this.kind = kind;
            this.detail = detail;
        }

        static Fail invalid(String d) {
            return new Fail(Kind2.INVALID, d);
        }

        static Fail notFound(String d) {
            return new Fail(Kind2.NOT_FOUND, d);
        }

        static Fail internal(String d) {
            return new Fail(Kind2.INTERNAL, d);
        }

        static Fail forbidden(String d) {
            return new Fail(Kind2.FORBIDDEN, d);
        }

        static Fail invite(String code) {
            return new Fail(Kind2.INVITE, code);
        }

        /** intentd's {@code Error::to_string}. */
        String display() {
            return switch (kind) {
                case INVALID -> "invalid params: " + detail;
                case INVALID_INPUT -> "invalid input: " + detail;
                case NOT_FOUND -> "not found: " + detail;
                case INTERNAL -> "internal error: " + detail;
                case UNSUPPORTED -> "unsupported: " + detail;
                case FORBIDDEN -> "forbidden: " + detail;
                case INVITE -> inviteMessage(detail);
                case HOST_MEMBERSHIP -> "workspace access is inherited; change host membership instead";
                case LISTENER_DOWN -> "unsupported: TCP listener is not running — ensure the WSS listener is enabled " + "(server.wsApi.enabled) and started successfully (check daemon logs for bind " + "errors, e.g. port already in use) before pairing";
                case TUNNEL_DOWN -> "tunnel is not running — invite links are tunnel-only; enable the tunnel " + "(server.tunnel.enabled) and wait for it to come up before inviting";
                case RATE_LIMITED -> detail;
                case UNVERIFIABLE -> "cannot verify identity on " + detail;
            };
        }

        /** intentd's {@code Error::code}. */
        int code() {
            return switch (kind) {
                case INVALID, INVALID_INPUT, NOT_FOUND, HOST_MEMBERSHIP -> RpcException.INVALID_PARAMS;
                case FORBIDDEN -> -32003;
                case INVITE -> inviteCode(detail);
                default -> RpcException.INTERNAL;
            };
        }

        /** {@code domain_to_rpc} ({@code workspace_err} when {@code workspaceMethod}). */
        RpcException rpc(boolean workspaceMethod) {
            return switch (kind) {
                case INVALID, INVALID_INPUT -> RpcException.invalidParams(display());
                case NOT_FOUND -> RpcException.notFound(workspaceMethod ? "Workspace not found" : display());
                case INTERNAL -> RpcException.internal(detail);
                case UNSUPPORTED -> RpcException.unsupported(detail);
                case FORBIDDEN -> RpcException.forbidden(detail);
                case RATE_LIMITED -> new RpcException(RpcException.INTERNAL, detail, Map.of("code", "rate-limited"));
                default -> respond();
            };
        }

        /** The invite fast path's {@code respond}: only the routable kinds carry data. */
        RpcException respond() {
            Map<String, Object> data = switch (kind) {
                case INVITE -> Map.of("code", detail);
                case LISTENER_DOWN -> Map.of("code", "listener-down");
                case TUNNEL_DOWN -> Map.of("code", "tunnel-down");
                case INVALID, INVALID_INPUT -> Map.of("code", "invalid-params");
                case HOST_MEMBERSHIP -> Map.of("code", "host-membership-required");
                case UNVERIFIABLE -> {
                    var d = new LinkedHashMap<String, Object>();
                    d.put("code", "identity-unverifiable");
                    d.put("host", detail);
                    yield d;
                }
                default -> null;
            };
            return new RpcException(code(), display(), data);
        }
    }

    /** {@code InviteErrorKind::message}. */
    static String inviteMessage(String code) {
        return switch (code) {
            case "invite-not-found" -> "invalid params: invite not found";
            case "invite-scope-mismatch" -> "invalid params: invitation scope does not match";
            case "access-revoked" -> "invalid params: access was revoked during proof; start a new join";
            case "invite-expired" -> "invalid params: invite has expired";
            case "invite-revoked" -> "invalid params: invite was revoked";
            case "invite-redeemed" -> "invalid params: invite was already redeemed";
            case "invite-pin-mismatch" -> "invalid params: this invite is pinned to a different GitHub account";
            case "invite-pin-unknown" -> "invalid params: pinLogin does not name a GitHub account";
            case "github-identity-required" -> "unsupported: sharing requires the host owner's connected forge identity — " + "connect GitHub (github.connect) or GitLab (sourceControl.connect) to create " + "or redeem invites";
            case "primary-identity-locked" -> "unsupported: the primary GitHub identity cannot change while other " + "principals or open invites exist";
            case "invite-flow-busy" -> "internal error: the host is throttling invite requests; retry shortly";
            case "guest-limit" -> "invalid params: this workspace has reached its guest limit (collaborators " + "plus open invites); revoke an invite or remove a member first";
            case "workspace-full" -> "invalid params: this workspace has reached its guest limit; ask the owner " + "to make room";
            case "credential-invalid" -> "invalid params: the credential is unknown to this host or was revoked; " + "join through the GitHub identity proof instead";
            case "proof-invalid" -> "invalid params: the gist does not prove the claimed GitHub identity for " + "this invite";
            case "proof-expired" -> "invalid params: the identity-proof nonce expired; request a new challenge";
            case "github-unreachable" -> "internal error: GitHub could not be reached to verify the identity proof";
            case "owner-self-join" -> "invalid params: this GitHub account owns the host; open it from your " + "paired daemons instead of joining as a guest";
            case "workspace-archived" -> "invalid params: this workspace is archived; unarchive it before inviting " + "or adding members";
            default -> code;
        };
    }

    /** {@code InviteErrorKind::code}: the daemon-side conditions are internal. */
    static int inviteCode(String code) {
        return switch (code) {
            case "github-identity-required", "primary-identity-locked", "invite-flow-busy", "github-unreachable" -> RpcException.INTERNAL;
            default -> RpcException.INVALID_PARAMS;
        };
    }

    // ---- credentialed connections -----------------------------------------------------------

    /** intentd's caller allowlists ({@code catalog.rs}, {@code events.rs}). */
    record Access(Set<String> collaboratorMethods, Set<String> memberMethods, Set<String> collaboratorEvents,
                  Set<String> memberEvents) {
        @SuppressWarnings("unchecked")
        static Access load() {
            try (var in = Sharing.class.getResourceAsStream("/dev/intentapp/intentd/rpc/access.json")) {
                var m = (Map<String, Object>) Json.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
                Function<String, Set<String>> set = k -> Set.copyOf((List<String>) m.get(k));
                return new Access(set.apply("collaboratorMethods"), set.apply("memberMethods"), set.apply("collaboratorEvents"),
                        set.apply("memberEvents"));
            } catch (IOException | RuntimeException e) {
                throw new IllegalStateException("cannot load rpc/access.json", e);
            }
        }
    }

    private final Access access = Access.load();

    /**
     * {@code validate_token}'s credential half: the non-primary principal of
     * an active credential (its {@code last_used_at} stamped), else null.
     */
    String resolveCredential(String token) {
        return resolveCredentialByHash(hashSecret(token));
    }

    /**
     * {@code resolve_principal_credential} by precomputed SHA-256 hex token
     * hash (used by {@link MediaService} to re-validate bound principal
     * tickets on every HTTP request).
     */
    String resolveCredentialByHash(String hash) {
        var r = rows(
                "SELECT c.principal_id FROM principal_credential c JOIN principal p ON p.id = c.principal_id " + "WHERE c.token_hash = ? AND c.revoked_at IS NULL AND p.is_primary = 0",
                hash);
        if (r.isEmpty()) {
            return null;
        }
        store.tx(db -> store.exec(db, "UPDATE principal_credential SET last_used_at = ? WHERE token_hash = ? AND revoked_at IS NULL",
                now(), hash));
        return (String) r.getFirst().get("principal_id");
    }

    /** Whether a credentialed principal can see workspace {@code ws}. */
    boolean canSeeWorkspace(String principalId, String ws) {
        return visible(principalId, roleOf(principalId), ws);
    }

    /**
     * {@code get_host_role} without the not-found error: an unknown principal
     * is a guest.
     */
    private String roleOf(String principal) {
        try {
            return hostRole(principal);
        } catch (Fail f) {
            return "guest";
        }
    }

    /**
     * Whether a credentialed principal can see {@code ws}: members every
     * non-chief workspace, guests their own.
     */
    boolean visible(String principal, String role, String ws) {
        if (role.equals("owner")) {
            return true;
        }
        if (role.equals("member")) {
            return !WorkspaceService.CHIEF_ID.equals(ws) && !ws.startsWith("__home__:");
        }
        return memberRole(ws, principal) != null;
    }

    /** Whether a credentialed connection sees workspace {@code ws}. */
    public boolean sees(Router.Connection c, String ws) {
        String principal = c.principalId();
        return principal == null || visible(principal, roleOf(principal), ws);
    }

    /**
     * The connection allowlist (default deny, -32003 "Forbidden" with no
     * data) and, for a call naming a workspace or agent, the membership check
     * the services run (an unseen workspace or agent is not found).
     */
    RpcException check(Router.Connection c, String method, Map<String, Object> params) {
        String principal = c.principalId();
        String role = roleOf(principal);
        if (role.equals("owner")) {
            return null;
        }
        String canonical = switch (method) {
            case "workspace.getBrowserClient" -> "workspace.getPrimaryClient";
            case "workspace.setBrowserClient" -> "workspace.setPrimaryClient";
            default -> method;
        };
        if (!access.collaboratorMethods().contains(canonical) && !(role.equals("member") && access.memberMethods().contains(canonical))) {
            return new RpcException(-32003, "Forbidden", null);
        }
        if (params.get("workspaceId") instanceof String ws && !ws.isEmpty() && !visible(principal, role, ws)) {
            return RpcException.notFound("Workspace not found");
        }
        if (params.get("agentId") instanceof String agent && !agent.isEmpty()) {
            var r = rows("SELECT workspace_id FROM agent_session WHERE id = ?", agent);
            if (!r.isEmpty() && !visible(principal, role,
                    (String) r.getFirst().get("workspace_id"))) {
                return RpcException.notFound("Agent not found");
            }
        }
        return null;
    }

    /**
     * The event a credentialed connection may receive: an allowlisted type in a
     * workspace it sees.
     */
    boolean mayReceive(Router.Connection c, Map<String, Object> event) {
        String principal = c.principalId();
        String role = roleOf(principal);
        if (role.equals("owner")) {
            return true;
        }
        Object type = event.get("type");
        if (!access.collaboratorEvents().contains(type) && !(role.equals("member") && access.memberEvents().contains(type))) {
            return false;
        }
        // authenticatedDevices: a guest sees only its own principal's logical devices.
        if (role.equals("guest")
                && type instanceof String t
                && t.startsWith("client:")
                && !(event.get("data") instanceof Map<?, ?> d && principal.equals(d.get("principalId")))) {
            return false;
        }
        String ws = event.get("workspaceId") instanceof String w ? w : "";
        return ws.isEmpty() || visible(principal, role, ws);
    }

    /**
     * Closes a revoked principal's connections; the caller's own connection
     * closes after its reply ({@code principal.revokeSelf}).
     */
    private void revoked(String principal) {
        if (wss == null) {
            return;
        }
        if (principal.equals(Caller.principalId())) {
            Router.afterReply(() -> wss.server().closePrincipal(principal));
        } else {
            wss.server().closePrincipal(principal);
        }
    }

    // ---- registration ----------------------------------------------------------------------

    public void register(Router router) {
        router.register("principal.list", (p, c) -> domain(false, this::principalList));
        router.register("principal.revokeSelf", (p, c) -> domain(false, this::revokeSelf));
        router.register("workspace.members.list",
                (p, c) -> {
                    String ws = requireWorkspaceId(p);
                    return domain(true, () -> membersList(ws));
                });
        router.register("workspace.members.add",
                (p, c) -> {
                    String ws = requireWorkspaceId(p);
                    String principal = requireStr(p, "principalId");
                    return domain(true, () -> membersAdd(ws, principal));
                });
        router.register(
                "workspace.members.setRole",
                (p, c) -> {
                    String ws = requireWorkspaceId(p);
                    String principal = requireStr(p, "principalId");
                    String role = requireStr(p, "role");
                    if (!role.equals("collaborator") && !role.equals("manager")) {
                        throw RpcException.invalidParams("role must be collaborator or manager");
                    }
                    return domain(true, () -> membersSetRole(ws, principal, role));
                });
        router.register("workspace.members.remove",
                (p, c) -> {
                    String ws = requireWorkspaceId(p);
                    String principal = requireStr(p, "principalId");
                    return domain(true, () -> membersRemove(ws, principal));
                });
        router.register("workspace.members.leave",
                (p, c) -> {
                    String ws = requireWorkspaceId(p);
                    return domain(true, () -> membersLeave(ws));
                });
        router.register("workspace.invite.list",
                (p, c) -> {
                    String ws = requireWorkspaceId(p);
                    return domain(true, () -> inviteList(ws));
                });
        router.register("workspace.invite.revoke",
                (p, c) -> {
                    String ws = requireWorkspaceId(p);
                    String invite = requireStr(p, "inviteId");
                    return domain(false, () -> inviteRevoke(ws, invite));
                });
        router.register("workspace.invite.create", (p, c) -> createScoped(p.raw(), false));
        router.register("host.invite.create", (p, c) -> createScoped(p.raw(), true));
        router.register("host.members.list", (p, c) -> domain(false, this::hostMembersList));
        router.register("host.members.remove",
                (p, c) -> {
                    String principal = requireStr(p, "principalId");
                    return domain(false, () -> hostMembersRemove(principal));
                });
        router.register("host.invite.list", (p, c) -> domain(false, this::hostInviteList));
        router.register(
                "host.invite.searchAccounts",
                (p, c) -> {
                    String provider = requireStr(p, "provider");
                    Object host = p.raw().get("host");
                    if (host != null && !(host instanceof String)) {
                        throw RpcException.invalidParams("host must be a string");
                    }
                    String query = requireStr(p, "query");
                    Integer limit = null;
                    if (p.raw().containsKey("limit")) {
                        if (!(p.raw().get("limit") instanceof Long l) || l < 1 || l > 10) {
                            throw RpcException.invalidParams("limit must be an integer from 1 to 10");
                        }
                        limit = (int) (long) (Long) p.raw().get("limit");
                    }
                    Integer n = limit;
                    return domain(false, () -> searchAccounts(provider, (String) host, query, n));
                });
        if (wss != null) {
            wss.server().useInviteEndpoint(this::inviteFrame);
            wss.server().useCredentials(this::resolveCredential);
            wss.server().useGuestLimits(
                    () ->
                            new long[] {
                                settings != null && settings.effective("sharing.maxGuestConnections") instanceof Number n
                                        ? n.longValue()
                                        : 40,
                                settings != null && settings.effective("sharing.maxConnectionsPerGuest") instanceof Number n
                                        ? n.longValue()
                                        : 4
                            });
            wss.server().useHostMembership(pid -> {
                try {
                    return !hostRole(pid).equals("guest");
                } catch (Fail f) {
                    return false;
                }
            });
        }
        router.useAccessGate(this::check);
        Handler list = router.handler("workspace.list");
        if (list != null) {
            router.register(
                    "workspace.list",
                    (p, c) -> {
                        Object result = list.handle(p, c);
                        String principal = c == null ? null : c.principalId();
                        if (principal == null || !(result instanceof Map<?, ?> m) || !(m.get("workspaces") instanceof List<?> rows)) {
                            return result;
                        }
                        String role = roleOf(principal);
                        var out = new LinkedHashMap<String, Object>();
                        for (var e : m.entrySet()) {
                            out.put((String) e.getKey(), e.getValue());
                        }
                        out.put("workspaces",
                                rows.stream()
                                    .filter(r ->
                                        r instanceof Map<?, ?> row && row.get("id") instanceof String id && visible(principal, role, id))
                                    .toList());
                        return out;
                    });
        }
        events.useGuestVisibility(this::mayReceive);
        router.register("host.invite.revoke",
                (p, c) -> {
                    String invite = requireStr(p, "inviteId");
                    return domain(false, () -> hostInviteRevoke(invite));
                });
    }

    private interface Body {
        Object run();
    }

    private static Object domain(boolean workspaceMethod, Body body) {
        try {
            return body.run();
        } catch (Fail f) {
            throw f.rpc(workspaceMethod);
        }
    }

    private static String requireWorkspaceId(Params p) {
        if (p.raw().get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: workspaceId");
    }

    private static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    // ---- helpers ---------------------------------------------------------------------------

    static String now() {
        return Ids.now();
    }

    static String isoAfter(long secs) {
        return Ids.iso(Instant.now().plusSeconds(secs));
    }

    static String hashSecret(String secret) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(secret.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** {@code random_hex_secret}: two simple UUIDs. */
    static String randomHexSecret() {
        return UUID.randomUUID()
                   .toString()
                   .replace("-", "")
                + UUID.randomUUID()
                      .toString()
                      .replace("-", "");
    }

    private List<Map<String, Object>> rows(String sql, Object... args) {
        return store.tx(db -> store.rows(db, sql, args));
    }

    private Map<String, Object> primary() {
        var r = rows("SELECT * FROM principal WHERE is_primary = 1");
        if (r.isEmpty()) {
            throw Fail.internal("primary principal missing");
        }
        return r.getFirst();
    }

    /**
     * The bound wire principal, else the primary principal (agents and the
     * daemon act as it).
     */
    String caller() {
        String bound = Caller.principalId();
        return bound != null ? bound : (String) primary().get("id");
    }

    private static String hostRoleOf(boolean primary, Object memberRole) {
        if (primary || "admin".equals(memberRole)) {
            return "owner";
        }
        return memberRole != null ? "member" : "guest";
    }

    /**
     * {@code get_host_role}: owner (primary or admin host_member), member
     * (host_member) or guest; unknown → not found.
     */
    String hostRole(String principalId) {
        var r = rows("SELECT is_primary, (SELECT h.role FROM host_member h WHERE h.principal_id = p.id) AS member_role FROM principal p WHERE id = ?", principalId);
        if (r.isEmpty()) {
            throw Fail.notFound("principal " + principalId);
        }
        var row = r.getFirst();
        boolean primary = row.get("is_primary") instanceof Long l && l == 1;
        return hostRoleOf(primary, row.get("member_role"));
    }

    /**
     * {@code gated_collaborator_caller}: the bound non-owner principal, or null
     * for the owner.
     */
    String gated() {
        String bound = Caller.principalId();
        if (bound == null) {
            return null;
        }
        try {
            return hostRole(bound).equals("owner") ? null : bound;
        } catch (Fail f) {
            return bound;
        }
    }

    private String memberRole(String ws, String principal) {
        var r = rows("SELECT role FROM workspace_member WHERE workspace_id = ? AND principal_id = ?",
                ws, principal);
        return r.isEmpty() ? null : (String) r.getFirst().get("role");
    }

    private static Fail notAMember(String ws) {
        return Fail.notFound("workspace " + ws);
    }

    private Map<String, Object> workspace(String ws) {
        var r = rows("SELECT * FROM workspace WHERE id = ?", ws);
        if (r.isEmpty()) {
            throw Fail.notFound("workspace " + ws);
        }
        return r.getFirst();
    }

    private static boolean archived(Map<String, Object> ws) {
        return ws.get("archived") instanceof Long l && l != 0;
    }

    /** {@code require_member}. */
    void requireMember(String ws) {
        String pid = gated();
        if (pid == null) {
            return;
        }
        String role;
        try {
            role = hostRole(pid);
        } catch (Fail f) {
            throw notAMember(ws);
        }
        if (role.equals("member")) {
            if (WorkspaceService.CHIEF_ID.equals(ws)) {
                throw notAMember(ws);
            }
            workspace(ws);
            return;
        }
        if (memberRole(ws, pid) == null) {
            throw notAMember(ws);
        }
    }

    /** {@code require_host_execution}. */
    void requireHostExecution(String what) {
        String pid = gated();
        if (pid != null && hostRole(pid).equals("guest")) {
            throw Fail.forbidden(what + " requires host membership");
        }
    }

    /** {@code require_owner}. */
    void requireOwner(String ws, String what) {
        String pid = gated();
        if (pid == null) {
            return;
        }
        String role = memberRole(ws, pid);
        if (role == null) {
            throw notAMember(ws);
        }
        if (!role.equals("owner")) {
            throw Fail.forbidden(what + " requires the workspace owner");
        }
    }

    /** {@code require_workspace_manager}. */
    void requireWorkspaceManager(String ws, String what) {
        String pid = gated();
        if (pid != null) {
            String role;
            try {
                role = hostRole(pid);
            } catch (Fail f) {
                throw notAMember(ws);
            }
            if (role.equals("member")) {
                if (WorkspaceService.CHIEF_ID.equals(ws)) {
                    throw notAMember(ws);
                }
                return;
            }
        }
        requireOwner(ws, what);
    }

    /** {@code require_administrator}. */
    void requireAdministrator(String what) {
        if (gated() != null) {
            throw Fail.forbidden(what + " requires the daemon administrator");
        }
    }

    int maxGuests() {
        return settings != null && settings.effective("sharing.maxGuestsPerWorkspace") instanceof Number n
                ? n.intValue()
                : 10;
    }

    /**
     * {@code count_workspace_guests().committed()}: guests plus open invitation
     * seats.
     */
    long committedGuests(String ws) {
        return store.tx(db -> committedGuests(db, ws));
    }

    long committedGuests(Connection db, String ws) throws SQLException {
        return guestCount(db, ws) + openInviteSeats(db, ws);
    }

    private long guestCount(Connection db, String ws) throws SQLException {
        var r = store.rows(db, "SELECT COUNT(*) AS n FROM workspace_member m WHERE m.workspace_id = ? AND m.role IN ('collaborator', 'manager') " + "AND NOT EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = m.principal_id)",
                ws);
        return (Long) r.getFirst().get("n");
    }

    private long openInviteSeats(Connection db, String ws) throws SQLException {
        var r = store.rows(db, "SELECT COUNT(*) AS n FROM workspace_invite i WHERE i.workspace_id = ? AND " + INVITE_OPEN,
                ws, now());
        return (Long) r.getFirst().get("n");
    }

    /** The effective roster size ({@code member_count}). */
    long memberCount(String ws) {
        return effectiveMembers(ws).size();
    }

    /** {@code list_effective_workspace_members}. */
    List<Map<String, Object>> effectiveMembers(String ws) {
        return rows("WITH people AS (SELECT principal_id FROM workspace_member WHERE workspace_id = ? "
                + "UNION SELECT principal_id FROM host_member WHERE ? <> ?) "
                + "SELECT p.*, m.role AS direct_role, h.principal_id IS NOT NULL AS is_host_member, h.role AS member_role, "
                + "CASE WHEN h.principal_id IS NOT NULL AND w.id <> ? THEN h.added_at ELSE m.added_at END AS member_added_at "
                + "FROM people x JOIN principal p ON p.id = x.principal_id JOIN workspace w ON w.id = ? "
                + "LEFT JOIN workspace_member m ON m.workspace_id = w.id AND m.principal_id = p.id "
                + "LEFT JOIN host_member h ON h.principal_id = p.id "
                + "ORDER BY p.is_primary DESC, member_added_at, p.id",
                ws, ws, WorkspaceService.CHIEF_ID, WorkspaceService.CHIEF_ID, ws);
    }

    private static boolean isPrimary(Map<String, Object> p) {
        return p.get("is_primary") instanceof Long l && l == 1;
    }

    private static Map<String, Object> withIdentity(Map<String, Object> row, Map<String, Object> p) {
        var identity = Principals.identity(p);
        if (identity != null) {
            row.put("identity", identity);
        }
        return row;
    }

    private void workspaceUpdated(String ws, Map<String, Object> changes) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.put("changes", changes);
        events.publish("workspace:updated", ws, data);
    }

    // ---- principal.list / revokeSelf ------------------------------------------------------

    Object principalList() {
        requireHostExecution("principal.list");
        var out = new ArrayList<Object>();
        for (var p : rows("SELECT p.*, h.role AS member_role FROM principal p " + "LEFT JOIN host_member h ON h.principal_id = p.id WHERE p.is_primary = 0 AND EXISTS " + "(SELECT 1 FROM principal_credential c WHERE c.principal_id = p.id AND c.revoked_at IS NULL) " + "ORDER BY p.created_at, p.id")) {
            var row = new LinkedHashMap<String, Object>();
            row.put("principalId", p.get("id"));
            row.put("login", p.get("login"));
            row.put("displayName", p.get("display_name"));
            row.put("avatarUrl", p.get("avatar_url"));
            row.put("githubUserId", p.get("github_user_id"));
            row.put("hostRole", hostRoleOf(false, p.get("member_role")));
            out.add(withIdentity(row, p));
        }
        return Map.of("principals", out);
    }

    /**
     * {@code principal_revoke_self_op}: the administrator is refused; a guest
     * or member revokes its credentials, leaves its workspaces and loses host
     * membership.
     */
    Object revokeSelf() {
        String self = caller();
        if (hostRole(self).equals("owner")) {
            throw Fail.invalid("the daemon administrator cannot revoke itself; use github.revoke or rotate the server token");
        }
        var removal = removeHostAccess(self, true);
        var out = new LinkedHashMap<String, Object>();
        out.put("revoked", true);
        out.put("credentials", removal.credentials());
        out.put("workspaces", (long) removal.workspaces().size());
        out.put("hostMembershipRemoved", removal.removed());
        return out;
    }

    /** What {@link #removeHostAccess} committed ({@code HostMemberRemoval}). */
    record Removal(boolean removed, long credentials, List<String> workspaces,
                   List<String> affected) {}

    /**
     * {@code remove_host_member_inner}: drops host membership; when it was
     * held (or {@code revokeGuest}), advances the authorization generation,
     * records the revocation, revokes the principal's credentials, removes its
     * guest memberships (every membership for a guest) and revokes the open
     * workspace invitations it issued, then publishes the changes.
     */
    Removal removeHostAccess(String principal, boolean revokeGuest) {
        Removal removal;
        authority.lock();
        try {
            removal = store.tx(
                    db -> {
                        if (!store.rows(db, "SELECT 1 FROM principal WHERE id = ? AND is_primary = 1", principal).isEmpty()) {
                            throw new Fail(Kind2.INVALID_INPUT, "the host owner cannot be removed");
                        }
                        boolean removed = store.exec(db, "DELETE FROM host_member WHERE principal_id = ?", principal) > 0;
                        if (!removed && !revokeGuest) {
                            return new Removal(false, 0, List.of(), List.of());
                        }
                        var affected = new ArrayList<String>();
                        if (removed) {
                            for (var r : store.rows(db, "SELECT id FROM workspace WHERE id <> ? AND substr(id, 1, 9) <> '__home__:' ORDER BY id", WorkspaceService.CHIEF_ID)) {
                                affected.add((String) r.get("id"));
                            }
                        }
                        String now = now();
                        bumpRevocation(db, principal);
                        long credentials = store.exec(db, "UPDATE principal_credential SET revoked_at = ? WHERE principal_id = ? AND revoked_at IS NULL", now, principal);
                        var workspaces = new ArrayList<String>();
                        for (var r : store.rows(db, "SELECT workspace_id FROM workspace_member WHERE principal_id = ? AND (role IN ('collaborator', 'manager') OR ?) ORDER BY workspace_id", principal, revokeGuest ? 1 : 0)) {
                            workspaces.add((String) r.get("workspace_id"));
                        }
                        store.exec(db, "DELETE FROM workspace_member WHERE principal_id = ? AND (role IN ('collaborator', 'manager') OR ?)", principal, revokeGuest ? 1 : 0);
                        if (removed) {
                            store.exec(db, "UPDATE workspace_invite AS i SET revoked_at = ? WHERE i.created_by_principal_id = ? AND " + INVITE_OPEN, now, principal, now);
                        }
                        return new Removal(removed, credentials, workspaces, affected);
                    });
        } finally {
            authority.unlock();
        }
        if (removal.removed() || revokeGuest) {
            revoked(principal);
        }
        if (removal.removed()) {
            hostMembersChanged(principal, "guest", "removed");
            for (String ws : removal.affected()) {
                var changes = new LinkedHashMap<String, Object>();
                changes.put("members", true);
                changes.put("removedPrincipalId", principal);
                changes.put("memberCount", memberCount(ws));
                changes.put("invites", true);
                workspaceUpdated(ws, changes);
            }
        } else {
            for (String ws : removal.workspaces()) {
                var changes = new LinkedHashMap<String, Object>();
                changes.put("members", true);
                changes.put("removedPrincipalId", principal);
                changes.put("memberCount", memberCount(ws));
                workspaceUpdated(ws, changes);
            }
        }
        return removal;
    }

    /**
     * Advances the authorization generation and records it as the principal's
     * revocation.
     */
    private void bumpRevocation(Connection db, String principal) throws SQLException {
        store.exec(db, "UPDATE host_membership_state SET authorization_generation = authorization_generation + 1 WHERE id = 1");
        store.exec(db, "INSERT INTO principal_revocation (principal_id, generation) " + "SELECT ?, authorization_generation FROM host_membership_state WHERE id = 1 " + "ON CONFLICT(principal_id) DO UPDATE SET generation = excluded.generation",
                principal);
        PushRelay.principalRevoked(principal);
    }

    // ---- workspace.members.* -------------------------------------------------------------

    Object membersList(String ws) {
        requireMember(ws);
        workspace(ws);
        var out = new ArrayList<Object>();
        for (var m : effectiveMembers(ws)) {
            boolean primary = isPrimary(m);
            boolean hostMember = m.get("is_host_member") instanceof Long l && l == 1;
            var row = new LinkedHashMap<String, Object>();
            row.put("principalId", m.get("id"));
            row.put("login", m.get("login"));
            row.put("displayName", m.get("display_name"));
            row.put("avatarUrl", m.get("avatar_url"));
            row.put("role",
                    primary ? "owner" : hostMember ? "collaborator" : m.get("direct_role"));
            row.put("hostRole", hostRoleOf(primary, m.get("member_role")));
            row.put("addedAt", m.get("member_added_at"));
            out.add(withIdentity(row, m));
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("members", out);
        result.put("guestCount", committedGuests(ws));
        result.put("guestLimit", (long) maxGuests());
        return result;
    }

    Object membersAdd(String ws, String principal) {
        requireWorkspaceManager(ws, "workspace.members.add");
        workspace(ws);
        var p = rows("SELECT * FROM principal WHERE id = ?", principal);
        if (p.isEmpty()) {
            throw Fail.invalid("unknown principal " + principal);
        }
        if (isPrimary(p.getFirst())) {
            throw Fail.invalid("principal " + principal + " is the primary principal and cannot be added as a guest");
        }
        boolean added = attachCollaborator(ws, principal);
        var out = new LinkedHashMap<String, Object>();
        out.put("added", added);
        out.put("memberCount", memberCount(ws));
        return out;
    }

    /**
     * {@code attach_collaborator} over {@code
     * add_workspace_collaborator_within_cap}.
     */
    boolean attachCollaborator(String ws, String principal) {
        int cap = maxGuests();
        String outcome = store.tx(
                db -> {
                    boolean inherited = !WorkspaceService.CHIEF_ID.equals(ws) && !store.rows(db, "SELECT 1 FROM host_member WHERE principal_id = ?", principal).isEmpty();
                    if (inherited) {
                        return "already";
                    }
                    var w = store.rows(db, "SELECT archived FROM workspace WHERE id = ?", ws);
                    if (!w.isEmpty() && archived(w.getFirst())) {
                        return "archived";
                    }
                    if (store.rows(db, "SELECT 1 FROM principal_credential WHERE principal_id = ? AND revoked_at IS NULL LIMIT 1", principal).isEmpty()) {
                        return "no-credential";
                    }
                    if (!store.rows(db, "SELECT 1 FROM workspace_member WHERE workspace_id = ? AND principal_id = ?", ws, principal).isEmpty()) {
                        return "already";
                    }
                    if (committedGuests(db, ws) >= cap) {
                        return "full";
                    }
                    store.exec(db, "INSERT INTO workspace_member (workspace_id, principal_id, role, added_at) VALUES (?,?,?,?)",
                            ws, principal, "collaborator", now());
                    return "added";
                });
        switch (outcome) {
            case "no-credential" -> throw Fail.invalid("principal " + principal + " has no active credential on this host");
            case "full" -> throw Fail.invite("guest-limit");
            case "archived" -> throw Fail.invite("workspace-archived");
            default -> {}
        }
        boolean added = outcome.equals("added");
        if (added) {
            var changes = new LinkedHashMap<String, Object>();
            changes.put("members", true);
            changes.put("addedPrincipalId", principal);
            changes.put("memberCount", memberCount(ws));
            workspaceUpdated(ws, changes);
        }
        return added;
    }

    Object membersSetRole(String ws, String principal, String role) {
        requireOwner(ws, "workspace.members.setRole");
        workspace(ws);
        String actor = gated();
        boolean changed = store.tx(
                db -> {
                    if (actor != null && store.rows(db, "SELECT 1 WHERE EXISTS(SELECT 1 FROM principal WHERE id = ? AND is_primary = 1) " + "OR EXISTS(SELECT 1 FROM workspace_member WHERE workspace_id = ? AND principal_id = ? AND role = 'owner')", actor, ws, actor).isEmpty()) {
                        throw Fail.forbidden("workspace.members.setRole requires the workspace owner");
                    }
                    var prev = store.rows(db, "SELECT role FROM workspace_member WHERE workspace_id = ? AND principal_id = ?", ws, principal);
                    if (prev.isEmpty()) {
                        throw Fail.notFound("workspace member " + principal);
                    }
                    String previous = (String) prev.getFirst().get("role");
                    if (previous.equals("owner")) {
                        throw Fail.invalid("the owner role is immutable");
                    }
                    if (!store.rows(db, "SELECT 1 WHERE EXISTS(SELECT 1 FROM host_member WHERE principal_id = ?) OR EXISTS(SELECT 1 FROM principal WHERE id = ? AND is_primary = 1)", principal, principal).isEmpty()) {
                        throw new Fail(Kind2.HOST_MEMBERSHIP, "");
                    }
                    if (previous.equals(role)) {
                        return false;
                    }
                    store.exec(db, "UPDATE workspace_member SET role = ? WHERE workspace_id = ? AND principal_id = ?", role, ws, principal);
                    return true;
                });
        if (changed) {
            var changes = new LinkedHashMap<String, Object>();
            changes.put("members", true);
            changes.put("rolePrincipalId", principal);
            changes.put("role", role);
            workspaceUpdated(ws, changes);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("workspaceId", ws);
        out.put("principalId", principal);
        out.put("role", role);
        out.put("changed", changed);
        return out;
    }

    Object membersRemove(String ws, String principal) {
        requireWorkspaceManager(ws, "workspace.members.remove");
        workspace(ws);
        return Map.of("removed", removeCollaborator(ws, principal));
    }

    /** {@code remove_collaborator_fenced} over {@code remove_workspace_guest}. */
    boolean removeCollaborator(String ws, String principal) {
        authority.lock();
        boolean removed;
        try {
            removed = store.tx(db -> {
                if (!store.rows(db, "SELECT 1 FROM host_member WHERE principal_id = ?", principal).isEmpty()) {
                    throw new Fail(Kind2.HOST_MEMBERSHIP, "");
                }
                if (!store.rows(db, "SELECT 1 FROM workspace_member WHERE workspace_id = ? AND principal_id = ? AND role = 'owner'",
                        ws, principal)
                          .isEmpty()) {
                    throw Fail.invalid("the workspace owner cannot leave or be removed");
                }
                return store.exec(db, "DELETE FROM workspace_member WHERE workspace_id = ? AND principal_id = ?",
                        ws, principal)
                        > 0;
            });
        } finally {
            authority.unlock();
        }
        if (removed) {
            var changes = new LinkedHashMap<String, Object>();
            changes.put("members", true);
            changes.put("removedPrincipalId", principal);
            changes.put("memberCount", memberCount(ws));
            workspaceUpdated(ws, changes);
        }
        return removed;
    }

    Object membersLeave(String ws) {
        String self = caller();
        requireMember(ws);
        workspace(ws);
        if (hostRole(self).equals("member")) {
            throw new Fail(Kind2.HOST_MEMBERSHIP, "");
        }
        String role = memberRole(ws, self);
        if (role == null) {
            throw Fail.notFound("workspace " + ws + " not found");
        }
        if (role.equals("owner")) {
            throw Fail.invalid("the owner of workspace " + ws + " cannot leave it");
        }
        return Map.of("left", removeCollaborator(ws, self));
    }

    // ---- workspace invitations ---------------------------------------------------------------

    /**
     * {@code invite_to_wire}: the row without secrets, plus scope, reusable and
     * (listed) url.
     */
    Map<String, Object> inviteWire(Map<String, Object> i, String url) {
        var w = new LinkedHashMap<String, Object>();
        w.put("id", i.get("id"));
        w.put("workspaceId", i.get("workspace_id"));
        w.put("createdByPrincipalId", i.get("created_by_principal_id"));
        var pin = pinIdentity(i);
        if (i.get("pin_identity_provider") instanceof String) {
            w.put("pinIdentity", pin);
        }
        putIfPresent(w, "pinGithubUserId", i.get("pin_github_user_id"));
        putIfPresent(w, "pinLogin", i.get("pin_login"));
        w.put("createdAt", i.get("created_at"));
        w.put("expiresAt", i.get("expires_at"));
        putIfPresent(w, "redeemedAt", i.get("redeemed_at"));
        putIfPresent(w, "redeemedByPrincipalId", i.get("redeemed_by_principal_id"));
        putIfPresent(w, "revokedAt", i.get("revoked_at"));
        w.put("redemptionCount", i.get("redemption_count"));
        w.put("scope", "workspace");
        w.put("reusable", pin == null);
        if (url != null) {
            w.put("url", url);
        }
        return w;
    }

    private static void putIfPresent(Map<String, Object> m, String k, Object v) {
        if (v != null) {
            m.put(k, v);
        }
    }

    /** {@code pin_identity_key}: the pinned triple, else the github.com id. */
    static Map<String, Object> pinIdentity(Map<String, Object> i) {
        var id = new LinkedHashMap<String, Object>();
        if (i.get("pin_identity_provider") instanceof String provider && i.get("pin_instance_host") instanceof String host && i.get("pin_external_user_id") instanceof String external) {
            id.put("provider", provider);
            id.put("host", host);
            id.put("externalUserId", external);
            return id;
        }
        if (i.get("pin_github_user_id") instanceof Long gh) {
            id.put("provider", "github");
            id.put("host", GITHUB_HOST);
            id.put("externalUserId", Long.toString(gh));
            return id;
        }
        return null;
    }

    Object inviteList(String ws) {
        requireWorkspaceManager(ws, "workspace.invite.list");
        workspace(ws);
        String tc = tcAddress();
        var out = new ArrayList<Object>();
        for (var i : rows("SELECT * FROM workspace_invite i WHERE i.workspace_id = ? AND " + INVITE_OPEN + " ORDER BY i.created_at, i.id",
                ws, now())) {
            String secret = (String) i.get("secret");
            out.add(inviteWire(i,
                    tc != null && secret != null && wss.isRunning()
                            ? inviteUrl((String) i.get("id"), secret, tc, false)
                            : null));
        }
        return Map.of("invites", out);
    }

    Object inviteRevoke(String ws, String inviteId) {
        requireWorkspaceManager(ws, "workspace.invite.revoke");
        workspace(ws);
        var i = rows("SELECT workspace_id FROM workspace_invite WHERE id = ?", inviteId);
        if (i.isEmpty() || !ws.equals(i.getFirst().get("workspace_id"))) {
            throw Fail.notFound("invite " + inviteId + " not found in workspace " + ws);
        }
        String now = now();
        boolean revoked = store.tx(db -> store.exec(db, "UPDATE workspace_invite AS i SET revoked_at = ? WHERE i.id = ? AND " + INVITE_OPEN,
                now, inviteId, now)
                > 0);
        if (revoked) {
            workspaceUpdated(ws, Map.of("invites", true));
        }
        return Map.of("revoked", revoked);
    }

    // ---- invitation links -------------------------------------------------------------------

    private static volatile Supplier<String> tunnelRoute = () -> null;

    /** Wires the live Tailcat address (the WSS controller's supervisor). */
    public static void useTunnelRoute(Supplier<String> route) {
        tunnelRoute = route;
    }

    /**
     * The live tunnel address invite links and pairing route through, or null
     * while the tunnel is off or down ({@code INTENTD_TEST_INVITE_TC_ADDRESS}
     * is a test seam that stands in for it).
     */
    /** The live Tailcat address only (pairing surfaces; no test seam). */
    static String liveTcAddress() {
        return tunnelRoute.get();
    }

    static String tcAddress() {
        String tc = System.getenv(TC_SEAM_ENV);
        return tc == null || tc.isBlank()
                ? tunnelRoute.get()
                : tc;
    }

    /** {@code encode_query_value}. */
    static String encodeQuery(String s) {
        var out = new StringBuilder();
        for (byte b : s.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xff;
            if (c >= 'A' && c <= 'Z'
                    || c >= 'a' && c <= 'z'
                    || c >= '0' && c <= '9'
                    || c == '-'
                    || c == '.'
                    || c == '_'
                    || c == '~'
                    || c == ':') {
                out.append((char) c);
            } else {
                out.append('%').append(String.format("%02X", c));
            }
        }
        return out.toString();
    }

    /** {@code build_invite_uri} (+ {@code &scope=host} for a host invitation). */
    String inviteUrl(String inviteId, String secret, String tc,
                     boolean host) {
        String url = "intent://invite?v=1&port="
                + wss.server().port()
                + "&fp="
                + encodeQuery(cert.fingerprint())
                + "&inviteId="
                + encodeQuery(inviteId)
                + "&secret="
                + encodeQuery(secret)
                + "&tc="
                + encodeQuery(tc);
        return host ? url + "&scope=host" : url;
    }

    /**
     * {@code link_envelope}: the listener must be up and the tunnel address
     * known.
     */
    private String envelope() {
        if (!wss.isRunning()) {
            throw new Fail(Kind2.LISTENER_DOWN, "");
        }
        String tc = tcAddress();
        if (tc == null) {
            throw new Fail(Kind2.TUNNEL_DOWN, "");
        }
        return tc;
    }

    private static String strParam(Map<String, Object> p, String key) {
        if (p.get(key) instanceof String s && !s.strip().isEmpty()) {
            return s.strip();
        }
        throw Fail.invalid("missing or invalid `" + key + "`");
    }

    private static String optStrParam(Map<String, Object> p, String key) {
        Object v = p.get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            return s;
        }
        throw Fail.invalid("`" + key + "` must be a string");
    }

    /** A {@code pinLogin} / {@code pinProvider} / {@code pinHost} triple. */
    record Pin(String login, String provider, String host) {}

    /**
     * {@code create_scoped_json}: params, then the link envelope, then the
     * service call.
     */
    Object createScoped(Map<String, Object> p, boolean host) {
        try {
            String ws = null;
            Pin pin;
            Long expires = null;
            if (host) {
                if (p.containsKey("workspaceId") || p.containsKey("expiresInSecs")) {
                    throw Fail.invalid("host invitations do not accept workspaceId or expiresInSecs");
                }
                pin = new Pin(strParam(p, "pinLogin"), strParam(p, "pinProvider"), optStrParam(p, "pinHost"));
            } else {
                ws = strParam(p, "workspaceId");
                String login = optStrParam(p, "pinLogin");
                if (login != null) {
                    pin = new Pin(login, optStrParam(p, "pinProvider"), optStrParam(p, "pinHost"));
                } else {
                    if (p.get("pinProvider") != null || p.get("pinHost") != null) {
                        throw Fail.invalid("`pinProvider` / `pinHost` require `pinLogin`");
                    }
                    pin = null;
                }
                Object e = p.get("expiresInSecs");
                if (e != null) {
                    if (!(e instanceof Long l) || l < 0) {
                        throw Fail.invalid("`expiresInSecs` must be a non-negative integer");
                    }
                    expires = l;
                }
            }
            String tc = envelope();
            Map<String, Object> result = host ? hostInviteCreate(pin) : workspaceInviteCreate(ws, pin, expires);
            @SuppressWarnings("unchecked")
            var invite = (Map<String, Object>) result.get("invite");
            String url = inviteUrl((String) invite.get("id"), (String) result.get("secret"),
                    tc, host);
            invite.put("url", url);
            result.put("url", url);
            result.put("hosts", List.of());
            result.put("port", (long) wss.server().port());
            result.put("fingerprint", cert.fingerprint());
            result.put("version", 1L);
            result.put("tcAddress", tc);
            return result;
        } catch (Fail f) {
            throw f.respond();
        }
    }

    /**
     * {@code require_owner_forge}: the owner's GitHub (or GitLab) account must
     * answer.
     */
    void requireOwnerForge() {
        switch (githubLink()) {
            case "connected" -> {}
            case "unreachable" -> throw Fail.invite("github-unreachable");
            default -> throw Fail.invite("github-identity-required");
        }
    }

    /** {@code github_link}: the repository credential's {@code GET /user}. */
    String githubLink() {
        try {
            GitHub.open(secrets).user();
            return "connected";
        } catch (ScError e) {
            return e.kind == Kind.NOT_CONFIGURED || e.kind == Kind.AUTH
                    ? "not-connected"
                    : "unreachable";
        }
    }

    /** {@code Provider::parse}. */
    static String parseProvider(String raw) {
        String p = raw.strip();
        if (p.equals("github") || p.equals("gitlab")) {
            return p;
        }
        throw Fail.invalid("provider must be \"github\" or \"gitlab\" (got " + Json.write(p) + ")");
    }

    /** {@code valid_login}. */
    static boolean validLogin(String login, boolean github) {
        if (login.isEmpty()) {
            return false;
        }
        if (github) {
            return login.length() <= 39 && login.chars().allMatch(c -> c < 128 && (Character.isLetterOrDigit(c) || c == '-'));
        }
        return login.length() <= 255 && login.chars().allMatch(c ->
                c < 128
                        && (Character.isLetterOrDigit(c)
                                || c == '.'
                                || c == '_'
                                || c == '-'));
    }

    /** {@code resolve_pin} for a GitHub pin: the account id behind the login. */
    Map<String, Object> resolvePin(Map<String, Object> own, Pin pin) {
        String provider;
        if (pin.provider() != null && !pin.provider()
                .strip()
                .isEmpty()) {
            provider = parseProvider(pin.provider());
        } else if (own != null && ("github".equals(own.get("provider")) || "gitlab".equals(own.get("provider")))) {
            provider = (String) own.get("provider");
        } else {
            throw Fail.invalid("pinProvider is required without a linked primary identity");
        }
        String login = pin.login().strip();
        if (!validLogin(login, provider.equals("github"))) {
            throw Fail.invite("invite-pin-unknown");
        }
        if (pin.host() != null && pin.host()
                .strip()
                .isEmpty()) {
            throw Fail.invalid("host must not be blank");
        }
        if (!provider.equals("github") || pin.host() != null && !pin.host()
                .strip()
                .equalsIgnoreCase(GITHUB_HOST)) {
            throw Fail.invite("invite-pin-unknown");
        }
        User user;
        try {
            user = GitHub.mapUser(GitHub.anonymous().get("/users/" + login, null));
        } catch (ScError e) {
            if (e.kind == Kind.NOT_FOUND) {
                throw Fail.invite("invite-pin-unknown");
            }
            if (e.kind == Kind.RATE_LIMITED) {
                throw new Fail(Kind2.RATE_LIMITED, e.getMessage());
            }
            throw Fail.internal(e.getMessage());
        }
        if (user.id() == null) {
            throw Fail.invite("invite-pin-unknown");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("provider", "github");
        out.put("host", GITHUB_HOST);
        out.put("externalUserId", Long.toString(user.id()));
        out.put("login", user.login());
        return out;
    }

    Map<String, Object> workspaceInviteCreate(String ws, Pin pin, Long expiresInSecs) {
        requireWorkspaceManager(ws, "workspace.invite.create");
        if (archived(workspace(ws))) {
            throw Fail.invite("workspace-archived");
        }
        requireOwnerForge();
        long ttl = expiresInSecs == null ? DEFAULT_INVITE_TTL_SECS : expiresInSecs;
        if (ttl == 0 || ttl > MAX_INVITE_TTL_SECS) {
            throw Fail.invalid("expiresInSecs must be between 1 and " + MAX_INVITE_TTL_SECS);
        }
        String creator = caller();
        int cap = maxGuests();
        if (committedGuests(ws) >= cap) {
            throw Fail.invite("guest-limit");
        }
        Map<String, Object> resolved = pin == null || pin.login()
                        .strip()
                        .isEmpty()
                ? null
                : resolvePin(Principals.identity(primary()), pin);
        String secret = randomHexSecret();
        String id = UUID.randomUUID().toString();
        String now = now();
        String expiresAt = isoAfter(ttl);
        String outcome = store.tx(db -> {
            var w = store.rows(db, "SELECT archived, legacy_author_principal_id, owner_principal_id FROM workspace WHERE id = ?", ws);
            if (w.isEmpty() || archived(w.getFirst())) {
                return "archived";
            }
            if (committedGuests(db, ws) >= cap) {
                return "full";
            }
            if (w.getFirst().get("legacy_author_principal_id") == null) {
                Object owner = w.getFirst().get("owner_principal_id");
                store.exec(db, "UPDATE workspace SET legacy_author_principal_id = ? WHERE id = ?",
                        owner != null ? owner : creator, ws);
            }
            store.exec(
                    db,
                    "INSERT INTO workspace_invite (id, workspace_id, secret_hash, created_by_principal_id, pin_github_user_id, pin_login, " + "created_at, expires_at, secret, redemption_count, pin_identity_provider, pin_instance_host, pin_external_user_id) " + "VALUES (?,?,?,?,?,?,?,?,?,0,?,?,?)",
                    id,
                    ws,
                    hashSecret(secret),
                    creator,
                    resolved == null ? null : Long.parseLong((String) resolved.get("externalUserId")),
                    resolved == null ? null : resolved.get("login"),
                    now,
                    expiresAt,
                    secret,
                    resolved == null ? null : resolved.get("provider"),
                    resolved == null ? null : resolved.get("host"),
                    resolved == null ? null : resolved.get("externalUserId"));
            return "inserted";
        });
        switch (outcome) {
            case "archived" -> throw Fail.invite("workspace-archived");
            case "full" -> throw Fail.invite("guest-limit");
            default -> {}
        }
        workspaceUpdated(ws, Map.of("invites", true));
        var row = rows("SELECT * FROM workspace_invite WHERE id = ?", id).getFirst();
        var out = new LinkedHashMap<String, Object>();
        out.put("invite", inviteWire(row, null));
        out.put("secret", secret);
        return out;
    }

    // ---- host membership ----------------------------------------------------------------------

    Object hostMembersList() {
        requireAdministrator("host.members.list");
        var members = new ArrayList<Object>();
        long revision = 0;
        for (var r : rows("SELECT p.*, CASE WHEN p.is_primary = 1 THEN p.created_at ELSE h.added_at END AS member_added_at, s.revision " + "FROM principal p LEFT JOIN host_member h ON h.principal_id = p.id CROSS JOIN host_membership_state s " + "WHERE s.id = 1 AND (p.is_primary = 1 OR h.principal_id IS NOT NULL) ORDER BY p.is_primary DESC, member_added_at, p.id")) {
            revision = (Long) r.get("revision");
            var m = new LinkedHashMap<String, Object>();
            m.put("principalId", r.get("id"));
            m.put("hostRole", isPrimary(r) ? "owner" : "member");
            m.put("login", r.get("login"));
            m.put("displayName", r.get("display_name"));
            m.put("avatarUrl", r.get("avatar_url"));
            if (r.get("identity_provider") instanceof String) {
                m.put("identity", Principals.identity(r));
            }
            m.put("addedAt", r.get("member_added_at"));
            members.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("members", members);
        out.put("revision", revision);
        return out;
    }

    long hostRevision() {
        return (Long) rows("SELECT revision FROM host_membership_state WHERE id = 1")
                .getFirst()
                .get("revision");
    }

    private void hostMembersChanged(String principal, String hostRole, String action) {
        var data = new LinkedHashMap<String, Object>();
        data.put("revision", hostRevision());
        data.put("principalId", principal);
        data.put("hostRole", hostRole);
        data.put("action", action);
        events.publish("host:members-changed", "", data);
    }

    private void hostInvitesChanged(String inviteId, String action) {
        var data = new LinkedHashMap<String, Object>();
        data.put("inviteId", inviteId);
        data.put("action", action);
        events.publish("host:invites-changed", "", data);
    }

    /** {@code host_members_remove_op} over {@code remove_host_member_by_owner}. */
    Object hostMembersRemove(String principal) {
        requireAdministrator("host.members.remove");
        return Map.of("removed", removeHostAccess(principal, false).removed());
    }

    /** {@code host_invite_to_wire}. */
    Map<String, Object> hostInviteWire(Map<String, Object> i, String url) {
        var w = new LinkedHashMap<String, Object>();
        w.put("id", i.get("id"));
        w.put("createdByPrincipalId", i.get("created_by_principal_id"));
        var pin = new LinkedHashMap<String, Object>();
        pin.put("provider", i.get("pin_identity_provider"));
        pin.put("host", i.get("pin_instance_host"));
        pin.put("externalUserId", i.get("pin_external_user_id"));
        w.put("pinIdentity", pin);
        w.put("pinLogin", i.get("pin_login"));
        w.put("createdAt", i.get("created_at"));
        w.put("expiresAt", i.get("expires_at"));
        putIfPresent(w, "redeemedAt", i.get("redeemed_at"));
        putIfPresent(w, "redeemedByPrincipalId", i.get("redeemed_by_principal_id"));
        putIfPresent(w, "revokedAt", i.get("revoked_at"));
        w.put("redemptionCount", i.get("redemption_count"));
        w.put("scope", "host");
        w.put("role", "member");
        w.put("reusable", false);
        if ("github".equals(i.get("pin_identity_provider")) && GITHUB_HOST.equals(i.get("pin_instance_host"))) {
            try {
                w.put("pinGithubUserId", Long.parseLong((String) i.get("pin_external_user_id")));
            } catch (NumberFormatException ignored) {
                // Not a numeric GitHub id.
            }
        }
        if (url != null) {
            w.put("url", url);
        }
        return w;
    }

    Map<String, Object> hostInviteCreate(Pin pin) {
        requireAdministrator("host.invite.create");
        parseProvider(pin.provider());
        if (pin.login()
               .strip()
               .isEmpty()) {
            throw Fail.invalid("pinLogin must not be blank");
        }
        requireOwnerForge();
        String creator = caller();
        var resolved = resolvePin(null, pin);
        String secret = randomHexSecret();
        String id = UUID.randomUUID().toString();
        store.tx(
                db -> store.exec(
                        db,
                        "INSERT INTO host_invite (id, secret_hash, secret, created_by_principal_id, pin_identity_provider, " + "pin_instance_host, pin_external_user_id, pin_login, created_at, expires_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                        id,
                        hashSecret(secret),
                        secret,
                        creator,
                        resolved.get("provider"),
                        resolved.get("host"),
                        resolved.get("externalUserId"),
                        resolved.get("login"),
                        now(),
                        isoAfter(DEFAULT_INVITE_TTL_SECS)));
        hostInvitesChanged(id, "created");
        var row = rows("SELECT * FROM host_invite WHERE id = ?", id).getFirst();
        var out = new LinkedHashMap<String, Object>();
        out.put("invite", hostInviteWire(row, null));
        out.put("secret", secret);
        return out;
    }

    /** {@code build_user_search_query}: the login prefix, as a user-login search. */
    static String userSearchQuery(String input) {
        String t = input.strip();
        if (t.startsWith("@")) {
            t = t.substring(1).stripLeading();
        }
        int n = 0;
        while (n < t.length()
                && t.charAt(n) < 128
                && (Character.isLetterOrDigit(t.charAt(n)) || t.charAt(n) == '-')) {
            n++;
        }
        return n == 0 ? "" : t.substring(0, n) + " in:login type:user";
    }

    /**
     * {@code host_invite_search_accounts_op} for GitHub: an anonymous
     * {@code /search/users} lookup of a login prefix (at least 2 characters).
     */
    Object searchAccounts(String providerRaw, String host, String query,
                          Integer limitParam) {
        requireAdministrator("host.invite.searchAccounts");
        String provider = parseProvider(providerRaw);
        if (host != null && host.strip().isEmpty()) {
            throw Fail.invalid("host must not be blank");
        }
        if (!provider.equals("github") || host != null && !host.strip().equalsIgnoreCase(GITHUB_HOST)) {
            throw Fail.invite("github-identity-required");
        }
        int limit = limitParam == null ? 8 : limitParam;
        String q = query.strip();
        if (q.startsWith("@")) {
            q = q.substring(1);
        }
        if (!q.isEmpty() && !validLogin(q, true)) {
            throw Fail.invalid("query must be a valid account username prefix");
        }
        if (q.length() < 2) {
            return Map.of("users", List.of());
        }
        String url = GitHub.apiBase()
                + "/search/users?q="
                + URLEncoder.encode(userSearchQuery(q), StandardCharsets.UTF_8)
                + "&per_page="
                + limit
                + "&page=1";
        HttpResponse<byte[]> resp;
        try (var client = HttpClient.newBuilder()
                .connectTimeout(GitHub.CONNECT_TIMEOUT)
                .followRedirects(Redirect.NEVER)
                .build()) {
            resp = client.send(
                    HttpRequest.newBuilder(URI.create(url))
                            .timeout(GitHub.READ_TIMEOUT)
                            .header("User-Agent", "intentd")
                            .GET()
                            .build(),
                    BodyHandlers.ofByteArray());
        } catch (IOException | IllegalArgumentException e) {
            throw Fail.internal("source control api error: account search request failed");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Fail.internal("source control api error: account search request failed");
        }
        int status = resp.statusCode();
        String body = new String(resp.body(), StandardCharsets.UTF_8);
        if (resp.body().length > 256 * 1024) {
            throw Fail.internal("source control decode error: account search response too large");
        }
        Object parsed;
        try {
            parsed = Json.parse(body);
        } catch (RuntimeException e) {
            parsed = null;
        }
        if (status == 429
                || status == 403
                        && parsed instanceof Map<?, ?> m
                        && m.get("message") instanceof String msg
                        && msg.toLowerCase(Locale.ROOT).contains("rate limit")) {
            throw new Fail(Kind2.RATE_LIMITED, "source control rate limited: account search rate limited");
        }
        if (status == 401 || status == 403) {
            throw new Fail(Kind2.UNVERIFIABLE, GITHUB_HOST);
        }
        if (status < 200 || status >= 300) {
            throw Fail.internal("source control api error: account directory unavailable (" + status + " " + reason(status) + ")");
        }
        if (!(parsed instanceof Map<?, ?> m) || !(m.get("items") instanceof List<?> items)) {
            throw Fail.internal(parsed == null ? "source control decode error: invalid account search response" : "source control decode error: account search items missing");
        }
        var seen = new HashSet<Long>();
        var users = new ArrayList<Object>();
        for (Object item : items) {
            if (!(item instanceof Map<?, ?> u)
                    || !(u.get("id") instanceof Long id)
                    || id < 0
                    || !(u.get("login") instanceof String)) {
                throw Fail.internal("source control decode error: invalid account search users");
            }
        }
        for (Object item : items.subList(0, Math.min(limit, items.size()))) {
            var u = (Map<?, ?>) item;
            long id = (Long) u.get("id");
            String login = (String) u.get("login");
            if (id <= 0 || !validLogin(login, true) || !seen.add(id)) {
                continue;
            }
            var identity = new LinkedHashMap<String, Object>();
            identity.put("provider", "github");
            identity.put("host", GITHUB_HOST);
            identity.put("externalUserId", Long.toString(id));
            var row = new LinkedHashMap<String, Object>();
            row.put("identity", identity);
            row.put("login", login);
            row.put("name", u.get("name"));
            row.put("avatarUrl", u.get("avatar_url"));
            users.add(row);
        }
        return Map.of("users", users);
    }

    private static String reason(int status) {
        return switch (status) {
            case 404 -> "Not Found";
            case 500 -> "Internal Server Error";
            case 502 -> "Bad Gateway";
            case 503 -> "Service Unavailable";
            default -> "";
        };
    }

    Object hostInviteList() {
        requireAdministrator("host.invite.list");
        String tc = tcAddress();
        var out = new ArrayList<Object>();
        for (var i : rows(
                "SELECT * FROM host_invite WHERE revoked_at IS NULL AND redeemed_at IS NULL AND expires_at > ? ORDER BY created_at, id",
                now())) {
            String secret = (String) i.get("secret");
            out.add(hostInviteWire(i,
                    tc != null && secret != null && wss.isRunning()
                            ? inviteUrl((String) i.get("id"), secret, tc, true)
                            : null));
        }
        return Map.of("invites", out);
    }

    Object hostInviteRevoke(String inviteId) {
        requireAdministrator("host.invite.revoke");
        String now = now();
        boolean revoked = store.tx(db -> {
            if (store.rows(db, "SELECT 1 FROM host_invite WHERE id = ?", inviteId).isEmpty()) {
                throw Fail.notFound("host invite " + inviteId);
            }
            return store.exec(db, "UPDATE host_invite SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL AND redeemed_at IS NULL AND expires_at > ?",
                    now, inviteId, now)
                    > 0;
        });
        if (revoked) {
            hostInvitesChanged(inviteId, "revoked");
        }
        return Map.of("revoked", revoked);
    }

    // ---- invite redemption (the /invite endpoint) ----------------------------------------------

    static final String INVITE_ENDPOINT_ONLY = "the /invite endpoint serves invite.inspect, invite.accept, invite.challenge and invite.prove only";
    static final int NONCES_PER_INVITE = 8;
    static final int NONCES_TOTAL = 256;
    static final long NONCE_TTL_MS = 10 * 60 * 1000;
    static final int START_BURST = 8;

    /**
     * One /invite start token per 5 s; INTENTD_TEST_INVITE_REFILL_MS shortens
     * it for the e2e only.
     */
    static final long START_REFILL_NANOS = refillNanos(System.getenv("INTENTD_TEST_INVITE_REFILL_MS"));

    static long refillNanos(String override) {
        try {
            long ms = override == null ? 0 : Long.parseLong(override.strip());
            return ms > 0 ? ms * 1_000_000L : 5_000_000_000L;
        } catch (NumberFormatException e) {
            return 5_000_000_000L;
        }
    }

    private int throttleTokens = START_BURST;
    private long throttleRefill = System.nanoTime();

    /**
     * {@code RedeemThrottle::try_take}: a listener-wide burst of 8, one more
     * every 5 s.
     */
    synchronized boolean admitRedeem() {
        long now = System.nanoTime();
        long refilled = (now - throttleRefill) / START_REFILL_NANOS;
        if (refilled > 0) {
            throttleTokens = (int) Math.min(START_BURST, throttleTokens + refilled);
            throttleRefill = throttleTokens == START_BURST ? now : throttleRefill + refilled * START_REFILL_NANOS;
        }
        if (throttleTokens == 0) {
            return false;
        }
        throttleTokens--;
        return true;
    }

    /** A stored invitation of either scope. */
    record Scoped(String scope, Map<String, Object> row) {
        String id() {
            return (String) row.get("id");
        }

        Map<String, Object> pin() {
            if (scope.equals("workspace")) {
                return pinIdentity(row);
            }
            var id = new LinkedHashMap<String, Object>();
            id.put("provider", row.get("pin_identity_provider"));
            id.put("host", row.get("pin_instance_host"));
            id.put("externalUserId", row.get("pin_external_user_id"));
            return id;
        }
    }

    Scoped storedInvite(String id) {
        var w = rows("SELECT * FROM workspace_invite WHERE id = ?", id);
        if (!w.isEmpty()) {
            return new Scoped("workspace", w.getFirst());
        }
        var h = rows("SELECT * FROM host_invite WHERE id = ?", id);
        if (!h.isEmpty()) {
            return new Scoped("host", h.getFirst());
        }
        throw Fail.invite("invite-not-found");
    }

    /** {@code closed_kind} / the host invitation's twin, then the requested scope. */
    static void checkOpen(Scoped invite, String requested) {
        var r = invite.row();
        String now = now();
        String closed = null;
        if (r.get("revoked_at") != null) {
            closed = "invite-revoked";
        } else if (r.get("redeemed_at") != null && (invite.scope().equals("host") || invite.pin() != null)) {
            closed = "invite-redeemed";
        } else if (((String) r.get("expires_at")).compareTo(now) <= 0) {
            closed = "invite-expired";
        }
        if (closed != null) {
            throw Fail.invite(closed);
        }
        if (!invite.scope().equals(requested)) {
            throw Fail.invite("invite-scope-mismatch");
        }
    }

    Scoped openInvite(String id, String secret, String scope) {
        Scoped invite = storedInvite(id);
        if (!MessageDigest.isEqual(
                ((String) invite.row().get("secret_hash"))
                        .getBytes(StandardCharsets.UTF_8),
                hashSecret(secret).getBytes(StandardCharsets.UTF_8))) {
            throw Fail.invite("invite-not-found");
        }
        checkOpen(invite, scope);
        return invite;
    }

    Map<String, Object> preview(Scoped invite) {
        String name = settings == null
                ? null
                : settings.effective("sharing.machineName") instanceof String n && !n.strip().isEmpty()
                        ? n.strip()
                        : null;
        var out = new LinkedHashMap<String, Object>();
        if (invite.scope().equals("host")) {
            out.put("scope", "host");
            out.put("role", "member");
            out.put("pinIdentity", invite.pin());
        } else {
            String ws = (String) invite.row().get("workspace_id");
            var w = workspace(ws);
            out.put("scope", "workspace");
            out.put("role", "collaborator");
            out.put("workspaceId", ws);
            out.put("workspaceTitle", w.get("title"));
            out.put("pinIdentity", invite.pin());
        }
        out.put("collaborationName", name);
        return out;
    }

    private static Map<String, Object> withHost(Map<String, Object> result) {
        String host = HostAddresses.hostname();
        result.put("hostname", host);
        result.put("prettyHostname", host);
        return result;
    }

    Map<String, Object> inviteInspect(String id, String secret, String scope) {
        return withHost(preview(openInvite(id, secret, scope)));
    }

    Map<String, Object> inviteChallenge(String id, String secret, String scope) {
        Scoped invite = openInvite(id, secret, scope);
        requireOwnerForge();
        var out = preview(invite);
        long generation = (Long) rows("SELECT authorization_generation FROM host_membership_state WHERE id = 1")
                .getFirst()
                .get("authorization_generation");
        var bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        String nonce = Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(bytes);
        long issued = System.currentTimeMillis();
        String outcome = store.tx(db -> {
            store.exec(db, "DELETE FROM invite_nonce WHERE expires_at_ms <= ?", issued);
            var c = store.rows(db, "SELECT COALESCE(SUM(invite_id = ? AND claimed_at_ms IS NULL), 0) AS per, COUNT(*) AS total FROM invite_nonce",
                    invite.id())
                         .getFirst();
            if ((Long) c.get("per") >= NONCES_PER_INVITE || (Long) c.get("total") >= NONCES_TOTAL) {
                return "full";
            }
            return store.exec(
                    db,
                    "INSERT OR IGNORE INTO invite_nonce (nonce_hash, invite_id, scope, authorization_generation, issued_at_ms, expires_at_ms) " + "VALUES (?,?,?,?,?,?)",
                    hashSecret(nonce),
                    invite.id(),
                    scope,
                    generation,
                    issued,
                    issued + NONCE_TTL_MS)
                    == 1
                    ? "written" : "lost";
        });
        switch (outcome) {
            case "full" -> throw Fail.invite("invite-flow-busy");
            case "lost" -> throw Fail.internal("invite.challenge: a fresh nonce collided with an outstanding one");
            default -> {}
        }
        out.put("nonce", nonce);
        out.put("nonceExpiresAt", Ids.iso(Instant.ofEpochMilli(issued + NONCE_TTL_MS)));
        return withHost(out);
    }

    /** A verified forge account ({@code ForgeUser}). */
    record ForgeUser(Map<String, Object> identity, String login, String displayName,
                     String avatarUrl) {}

    Map<String, Object> inviteProve(
            String id,
            String secret,
            String nonce,
            String login,
            String proofId,
            String provider,
            String host,
            String scope) {
        login = login.strip();
        proofId = proofId.strip();
        if (!validLogin(login, false)) {
            throw Fail.invalid("`login` must be a forge login (alphanumerics, `.`, `_` or `-`)");
        }
        if (proofId.isEmpty() || !proofId.chars().allMatch(c -> c < 128 && Character.isLetterOrDigit(c))) {
            throw Fail.invalid("`proofId` / `gistId` must be a non-empty alphanumeric proof id");
        }
        Scoped invite = openInvite(id, secret, scope);
        requireOwnerForge();
        String p = provider == null || provider.strip().isEmpty()
                ? "github"
                : parseProvider(provider);
        if (host != null && host.strip().isEmpty()) {
            throw Fail.invalid("host must not be blank");
        }
        if (!p.equals("github") || host != null && !host.strip().equalsIgnoreCase(GITHUB_HOST)) {
            throw Fail.invite("github-identity-required");
        }
        if (!validLogin(login, true)) {
            throw Fail.invalid("`login` must be a GitHub login (1-39 alphanumerics or hyphens)");
        }
        var pin = invite.pin();
        if (pin != null && (!"github".equals(pin.get("provider")) || !GITHUB_HOST.equals(pin.get("host")))) {
            throw Fail.invite("invite-pin-mismatch");
        }
        String key = hashSecret(nonce.strip());
        long nowMs = System.currentTimeMillis();
        var slot = store.tx(db -> store.rows(db, "UPDATE invite_nonce SET claimed_at_ms = ? WHERE nonce_hash = ? AND claimed_at_ms IS NULL " + "RETURNING invite_id, scope, authorization_generation, issued_at_ms, expires_at_ms",
                nowMs, key));
        if (slot.isEmpty()) {
            throw Fail.invite("proof-invalid");
        }
        boolean[] retry = new boolean[1];
        ForgeUser user;
        try {
            user = verifyProof(invite, slot.getFirst(), scope, login, proofId,
                    nonce.strip(), retry);
        } finally {
            store.tx(db -> retry[0] ? store.exec(db, "UPDATE invite_nonce SET claimed_at_ms = NULL WHERE nonce_hash = ?", key) : store.exec(db, "DELETE FROM invite_nonce WHERE nonce_hash = ?", key));
        }
        return completeJoin(invite.id(), user, scope,
                (Long) slot.getFirst().get("authorization_generation"));
    }

    private ForgeUser verifyProof(
            Scoped invite,
            Map<String, Object> slot,
            String scope,
            String login,
            String proofId,
            String nonce,
            boolean[] retry) {
        if (!invite.id().equals(slot.get("invite_id")) || !scope.equals(slot.get("scope"))) {
            throw Fail.invite("proof-invalid");
        }
        if ((Long) slot.get("expires_at_ms") <= System.currentTimeMillis()) {
            throw Fail.invite("proof-expired");
        }
        long issuedSecs = (Long) slot.get("issued_at_ms") / 1000;
        var gh = GitHub.anonymous();
        Object gist;
        try {
            gist = gh.get("/gists/" + proofId, null);
        } catch (ScError e) {
            if (e.kind == Kind.NOT_FOUND || e.kind == Kind.DECODE) {
                throw Fail.invite("proof-invalid");
            }
            retry[0] = true;
            throw Fail.invite("github-unreachable");
        }
        String owner = GitHub.str(GitHub.obj(GitHub.at(gist, "owner")), "login");
        String created = gist instanceof Map<?, ?> g && g.get("created_at") instanceof String c
                ? c
                : null;
        if (owner == null
                || owner.isEmpty()
                || created == null
                || created.isEmpty()) {
            throw Fail.invite("proof-invalid");
        }
        String firstLine = GitHub.at(gist, "files", IdentityProofs.PROOF_FILE_NAME, "content") instanceof String content ? content.split("\n", -1)[0]
                .replaceAll("\r$", "")
                .strip()
                : null;
        Instant createdAt;
        try {
            createdAt = OffsetDateTime.parse(created).toInstant();
        } catch (DateTimeParseException e) {
            throw Fail.invite("proof-invalid");
        }
        if (!owner.equalsIgnoreCase(login) || !nonce.equals(firstLine) || createdAt.getEpochSecond() < issuedSecs) {
            throw Fail.invite("proof-invalid");
        }
        User user;
        try {
            user = GitHub.mapUser(gh.get("/users/" + login, null));
        } catch (ScError e) {
            if (e.kind == Kind.NOT_FOUND) {
                throw Fail.invite("proof-invalid");
            }
            retry[0] = true;
            throw Fail.invite("github-unreachable");
        }
        if (!user.login().equalsIgnoreCase(owner) || user.id() == null) {
            throw Fail.invite("proof-invalid");
        }
        var identity = new LinkedHashMap<String, Object>();
        identity.put("provider", "github");
        identity.put("host", GITHUB_HOST);
        identity.put("externalUserId", Long.toString(user.id()));
        return new ForgeUser(identity, user.login(), user.name(),
                user.avatarUrl());
    }

    Map<String, Object> inviteAccept(String id, String secret, String credential,
            String scope) {
        var holder = rows(
                "SELECT p.* FROM principal_credential c JOIN principal p ON p.id = c.principal_id WHERE c.token_hash = ? AND c.revoked_at IS NULL",
                hashSecret(credential));
        if (holder.isEmpty()) {
            throw Fail.invite("credential-invalid");
        }
        var principal = holder.getFirst();
        if (isPrimary(principal)) {
            throw Fail.invite("owner-self-join");
        }
        var identity = Principals.identity(principal);
        if (identity == null) {
            throw Fail.invite("credential-invalid");
        }
        Scoped invite = openInvite(id, secret, scope);
        requireOwnerForge();
        if (invite.pin() != null && !invite.pin().equals(identity)) {
            throw Fail.invite("invite-pin-mismatch");
        }
        var user = new ForgeUser(identity, (String) principal.get("login"),
                (String) principal.get("display_name"), (String) principal.get("avatar_url"));
        return commitJoin(invite, user, credential, 0);
    }

    Map<String, Object> completeJoin(String inviteId, ForgeUser user, String scope,
            long generation) {
        if (user.identity().equals(Principals.identity(primary()))) {
            throw Fail.invite("owner-self-join");
        }
        Scoped invite = storedInvite(inviteId);
        checkOpen(invite, scope);
        if (invite.pin() != null && !invite.pin().equals(user.identity())) {
            throw Fail.invite("invite-pin-mismatch");
        }
        return commitJoin(invite, user, null, generation);
    }

    /** {@code PRINCIPAL_BY_IDENTITY}. */
    private Map<String, Object> principalByIdentity(Connection db, Map<String, Object> identity) throws SQLException {
        var r = store.rows(db, "SELECT * FROM principal WHERE identity_provider = ? AND instance_host = ? AND external_user_id = ?",
                identity.get("provider"), identity.get("host"), identity.get("externalUserId"));
        return r.isEmpty() ? null : r.getFirst();
    }

    /**
     * Writes the joining principal's row (existing id, else a new one); returns
     * its id.
     */
    private String upsertPrincipal(Connection db, Map<String, Object> existing, ForgeUser user,
            String now)
            throws SQLException {
        var identity = user.identity();
        Long gh = "github".equals(identity.get("provider")) && GITHUB_HOST.equals(identity.get("host"))
                ? Long.parseLong((String) identity.get("externalUserId"))
                : null;
        if (existing != null) {
            store.exec(
                    db,
                    "UPDATE principal SET github_user_id = ?, login = ?, display_name = ?, avatar_url = ?, identity_provider = ?, " + "instance_host = ?, external_user_id = ?, updated_at = ? WHERE id = ?",
                    gh,
                    user.login(),
                    user.displayName(),
                    user.avatarUrl(),
                    identity.get("provider"),
                    identity.get("host"),
                    identity.get("externalUserId"),
                    now,
                    existing.get("id"));
            return (String) existing.get("id");
        }
        String id = UUID.randomUUID().toString();
        store.exec(
                db,
                "INSERT INTO principal (id, github_user_id, login, display_name, avatar_url, is_primary, created_at, updated_at, " + "identity_provider, instance_host, external_user_id) VALUES (?,?,?,?,?,0,?,?,?,?,?)",
                id,
                gh,
                user.login(),
                user.displayName(),
                user.avatarUrl(),
                now,
                now,
                identity.get("provider"),
                identity.get("host"),
                identity.get("externalUserId"));
        return id;
    }

    /**
     * The join's credential check: the presented token, or a proof under the
     * current generation.
     */
    private String credentialCheck(Connection db, Map<String, Object> existing, String existingToken,
            long generation)
            throws SQLException {
        if (existingToken != null) {
            if (existing == null || store.rows(db, "SELECT 1 FROM principal_credential WHERE token_hash = ? AND principal_id = ? AND revoked_at IS NULL",
                    hashSecret(existingToken), existing.get("id"))
                    .isEmpty()) {
                return "credential-invalid";
            }
            return null;
        }
        long current = (Long) store.rows(db, "SELECT authorization_generation FROM host_membership_state WHERE id = 1")
                .getFirst()
                .get("authorization_generation");
        Long revoked = null;
        if (existing != null) {
            var r = store.rows(db, "SELECT generation FROM principal_revocation WHERE principal_id = ?", existing.get("id"));
            revoked = r.isEmpty() ? null : (Long) r.getFirst().get("generation");
        }
        if (generation > current || revoked != null && revoked > generation) {
            return "access-revoked";
        }
        return null;
    }

    Map<String, Object> commitJoin(Scoped invite, ForgeUser user, String existingToken,
            long generation) {
        String token = existingToken != null ? existingToken : randomHexSecret();
        String tokenHash = hashSecret(token);
        authority.lock();
        try {
            return invite.scope().equals("host") ? commitHostJoin(invite, user, existingToken, generation, token, tokenHash) : commitWorkspaceJoin(invite, user, existingToken, generation, token, tokenHash);
        } finally {
            authority.unlock();
        }
    }

    private Map<String, Object> commitWorkspaceJoin(Scoped invite, ForgeUser user, String existingToken,
            long generation, String token, String tokenHash) {
        String inviteId = invite.id();
        String ws = (String) invite.row().get("workspace_id");
        int cap = maxGuests();
        String[] principalId = new String[1];
        String outcome = store.tx(
                db -> {
                    String now = now();
                    var w = store.rows(db, "SELECT archived FROM workspace WHERE id = ?", ws);
                    if (!w.isEmpty() && archived(w.getFirst())) {
                        return "workspace-archived";
                    }
                    var open = store.rows(db, "SELECT * FROM workspace_invite i WHERE i.id = ? AND i.workspace_id = ? AND " + INVITE_OPEN, inviteId, ws, now);
                    if (open.isEmpty()) {
                        return "closed";
                    }
                    if (store.rows(db, "SELECT 1 FROM principal p WHERE p.id = ? AND (p.is_primary = 1 OR EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = p.id) " + "OR EXISTS(SELECT 1 FROM workspace_member m WHERE m.principal_id = p.id AND m.workspace_id = ? AND m.role = 'owner'))",
                            open.getFirst().get("created_by_principal_id"), ws)
                             .isEmpty()) {
                        return "closed";
                    }
                    var pin = pinIdentity(open.getFirst());
                    if (pin != null && !pin.equals(user.identity())) {
                        return "invite-pin-mismatch";
                    }
                    var existing = principalByIdentity(db, user.identity());
                    if (existing != null && isPrimary(existing)) {
                        return "owner-self-join";
                    }
                    boolean effective = existing != null && !store.rows(db, "SELECT 1 FROM host_member WHERE principal_id = ?", existing.get("id")).isEmpty();
                    boolean already = effective || existing != null && !store.rows(db, "SELECT 1 FROM workspace_member WHERE workspace_id = ? AND principal_id = ?", ws, existing.get("id")).isEmpty();
                    if (!already && guestCount(db, ws) >= cap) {
                        return "workspace-full";
                    }
                    String refused = credentialCheck(db, existing, existingToken, generation);
                    if (refused != null) {
                        return refused;
                    }
                    String id = upsertPrincipal(db, existing, user, now);
                    principalId[0] = id;
                    if (store.exec(db, "UPDATE workspace_invite AS i SET redeemed_at = ?, redeemed_by_principal_id = ?, redemption_count = redemption_count + ? " + "WHERE i.id = ? AND i.workspace_id = ? AND " + INVITE_OPEN,
                            now, id, already ? 0 : 1, inviteId, ws, now)
                            == 0) {
                        throw Fail.internal("invite " + inviteId + " closed inside its own join transaction");
                    }
                    if (!effective) {
                        store.exec(db, "INSERT INTO workspace_member (workspace_id, principal_id, role, added_at) VALUES (?,?,?,?) " + "ON CONFLICT(workspace_id, principal_id) DO NOTHING",
                                ws, id, "collaborator", now);
                    }
                    if (existingToken == null) {
                        store.exec(db, "INSERT INTO principal_credential (token_hash, principal_id, created_at) VALUES (?,?,?)", tokenHash, id, now);
                    }
                    return already ? "rejoined" : "joined";
                });
        switch (outcome) {
            case "joined", "rejoined" -> {}
            case "closed" -> {
                var row = rows("SELECT * FROM workspace_invite WHERE id = ?", inviteId);
                String kind = "invite-not-found";
                if (!row.isEmpty()) {
                    try {
                        checkOpen(new Scoped("workspace", row.getFirst()), "workspace");
                    } catch (Fail f) {
                        kind = f.detail;
                    }
                }
                throw Fail.invite(kind);
            }
            default -> throw Fail.invite(outcome);
        }
        long count = memberCount(ws);
        var changes = new LinkedHashMap<String, Object>();
        if (outcome.equals("joined")) {
            changes.put("members", true);
            changes.put("invites", true);
            changes.put("addedPrincipalId", principalId[0]);
            changes.put("memberCount", count);
        } else {
            changes.put("invites", true);
            changes.put("memberCount", count);
        }
        workspaceUpdated(ws, changes);
        var p = rows("SELECT * FROM principal WHERE id = ?", principalId[0]).getFirst();
        var out = new LinkedHashMap<String, Object>();
        out.put("status", "authorized");
        out.put("token", token);
        out.put("principalId", principalId[0]);
        out.put("login", p.get("login"));
        out.put("workspaceId", ws);
        out.put("scope", "workspace");
        out.put("identity", Principals.identity(p));
        out.put("hostRole", hostRole(principalId[0]));
        return out;
    }

    private Map<String, Object> commitHostJoin(Scoped invite, ForgeUser user, String existingToken,
            long generation, String token, String tokenHash) {
        String inviteId = invite.id();
        String[] principalId = new String[1];
        boolean[] added = new boolean[1];
        String outcome = store.tx(
                db -> {
                    var r = store.rows(db, "SELECT * FROM host_invite WHERE id = ?", inviteId);
                    if (r.isEmpty()) {
                        return "invite-not-found";
                    }
                    var row = r.getFirst();
                    String now = now();
                    if (row.get("revoked_at") != null) {
                        return "invite-revoked";
                    }
                    if (row.get("redeemed_at") != null) {
                        return "invite-redeemed";
                    }
                    if (((String) row.get("expires_at")).compareTo(now) <= 0) {
                        return "invite-expired";
                    }
                    if (!new Scoped("host", row)
                            .pin()
                            .equals(user.identity())) {
                        return "invite-pin-mismatch";
                    }
                    var existing = principalByIdentity(db, user.identity());
                    if (existing != null && isPrimary(existing)) {
                        return "owner-self-join";
                    }
                    String refused = credentialCheck(db, existing, existingToken, generation);
                    if (refused != null) {
                        return refused;
                    }
                    String id = upsertPrincipal(db, existing, user, now);
                    principalId[0] = id;
                    added[0] = store.exec(db, "INSERT INTO host_member (principal_id, added_at) VALUES (?,?) ON CONFLICT(principal_id) DO NOTHING", id, now) > 0;
                    store.exec(db, "UPDATE host_invite SET redeemed_at = ?, redeemed_by_principal_id = ?, redemption_count = 1 WHERE id = ?", now, id, inviteId);
                    if (existingToken == null) {
                        store.exec(db, "INSERT INTO principal_credential (token_hash, principal_id, created_at) VALUES (?,?,?)", tokenHash, id, now);
                    }
                    return "joined";
                });
        if (!outcome.equals("joined")) {
            throw Fail.invite(outcome);
        }
        if (added[0]) {
            hostMembersChanged(principalId[0], "member", "added");
            for (var w : rows("SELECT workspace_id AS id FROM workspace_member WHERE principal_id = ? UNION SELECT w.id FROM workspace w WHERE w.id <> ? " + "AND substr(w.id, 1, 9) <> '__home__:'",
                    principalId[0], WorkspaceService.CHIEF_ID)) {
                workspaceUpdated((String) w.get("id"), Map.of("members", true));
            }
        }
        hostInvitesChanged(inviteId, "redeemed");
        var p = rows("SELECT * FROM principal WHERE id = ?", principalId[0]).getFirst();
        var out = new LinkedHashMap<String, Object>();
        out.put("status", "authorized");
        out.put("token", token);
        out.put("principalId", principalId[0]);
        out.put("login", p.get("login"));
        out.put("identity", Principals.identity(p));
        out.put("hostRole", "member");
        out.put("scope", "host");
        return out;
    }

    // ---- the /invite endpoint's frames -------------------------------------------------------

    private static String scopeParam(Map<String, Object> p) {
        if (!p.containsKey("scope")) {
            return "workspace";
        }
        if (p.get("scope") instanceof String s && (s.equals("workspace") || s.equals("host"))) {
            return s;
        }
        throw Fail.invalid("scope must be workspace or host");
    }

    /**
     * One text frame on {@code /invite} ({@code invite_connection_loop}): the
     * four redemption methods (each passes the listener-wide throttle), else
     * {@code -32001} for any frame with an id. Null: no reply.
     */
    public String inviteFrame(String text, Semaphore inflight) {
        Object value;
        try {
            value = Json.parse(text);
        } catch (RuntimeException e) {
            return Router.error(null, new RpcException(-32700, "Parse error", null));
        }
        if (!(value instanceof Map<?, ?> obj)) {
            return null;
        }
        Object idMember = obj.get("id");
        boolean classified = "2.0".equals(obj.get("jsonrpc"))
                && obj.get("method") instanceof String
                && (idMember == null || idMember instanceof String || idMember instanceof Number);
        String method = classified ? (String) obj.get("method") : null;
        boolean redeem = method != null && List.of("invite.inspect", "invite.accept", "invite.challenge", "invite.prove").contains(method);
        if (!redeem) {
            return obj.containsKey("id") ? Router.error(idMember, new RpcException(RpcException.UNAUTHORIZED, INVITE_ENDPOINT_ONLY, null)) : null;
        }
        boolean hasId = obj.containsKey("id");
        if (!admitRedeem() || !inflight.tryAcquire()) {
            return hasId ? Router.error(idMember, Fail.invite("invite-flow-busy").respond()) : null;
        }
        try {
            return redeemFrame(method, obj, idMember, hasId);
        } finally {
            inflight.release();
        }
    }

    private String redeemFrame(String method, Map<?, ?> obj,
            Object idMember, boolean hasId) {
        @SuppressWarnings("unchecked")
        Map<String, Object> p = obj.get("params") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
        Object result;
        try {
            result = switch (method) {
                        case "invite.inspect" -> inviteInspect(strParam(p, "inviteId"), strParam(p, "secret"), scopeParam(p));
                        case "invite.challenge" -> inviteChallenge(strParam(p, "inviteId"), strParam(p, "secret"), scopeParam(p));
                        case "invite.accept" -> {
                            String id = strParam(p, "inviteId");
                            String secret = strParam(p, "secret");
                            String credential = strParam(p, "credential");
                            yield inviteAccept(id, secret, credential, scopeParam(p));
                        }
                        default -> {
                            String id = strParam(p, "inviteId");
                            String secret = strParam(p, "secret");
                            String nonce = strParam(p, "nonce");
                            String login = strParam(p, "login");
                            String proofId = optStrParam(p, "proofId");
                            String gistId = optStrParam(p, "gistId");
                            if (proofId != null && gistId != null) {
                                throw Fail.invalid("`proofId` and `gistId` are aliases; pass exactly one");
                            }
                            if (proofId == null && gistId == null) {
                                throw Fail.invalid("`proofId` (or its alias `gistId`) is required");
                            }
                            String provider = optStrParam(p, "provider");
                            String host = optStrParam(p, "host");
                            yield inviteProve(
                                    id,
                                    secret,
                                    nonce,
                                    login,
                                    proofId != null ? proofId : gistId,
                                    provider,
                                    host,
                                    scopeParam(p));
                        }
                    };
        } catch (Fail f) {
            return hasId ? Router.error(idMember, f.respond()) : null;
        } catch (RuntimeException e) {
            return hasId ? Router.error(idMember, new RpcException(RpcException.INTERNAL, "internal error: " + e.getMessage(), null)) : null;
        }
        if (!hasId) {
            return null;
        }
        var response = new LinkedHashMap<String, Object>();
        response.put("jsonrpc", "2.0");
        response.put("id", idMember);
        response.put("result", result);
        return Json.write(response);
    }
}
