package dev.intentapp.intentd.service;

import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.CheckoutTransfer.Piece;
import dev.intentapp.intentd.service.CheckoutTransfer.PieceRequest;
import dev.intentapp.intentd.service.CheckoutTransfer.PieceSource;

/**
 * The backend's side of {@code ws.file.pull} (intentd {@code
 * checkout_transfer.rs} {@code pull_piece} / {@code file_pull_here}): pieces
 * of a local source come from this daemon's worktree, those of a remote
 * source from its machine ({@code checkoutRead}, nodeProtocol 16). A {@code
 * transferId} answers only the caller that opened it, for the same source
 * and path. Serves both a local caller's pull and a remote caller's {@code
 * file.pullData}.
 */
final class FilePulls {
    /** Reads pieces of remote agents' checkouts on their machines. */
    interface RemoteSource {
        boolean isRemote(String agentId);

        Piece read(String agentId, PieceRequest request);
    }

    private record Opened(String caller, String from, String path,
                          long used) {}

    private final AgentService agents;
    volatile RemoteSource remote;
    private volatile PieceSource local;
    private final Map<String, Opened> opened = new HashMap<>();

    FilePulls(AgentService agents) {
        this.agents = agents;
    }

    private PieceSource local() {
        var l = local;
        if (l == null) {
            synchronized (this) {
                if (local == null) {
                    // Snapshots never outlive the daemon that made them.
                    Path data = GitCredential.dataDir;
                    Path staging = data != null ? data.resolve("pulls") : Path.of(System.getProperty("java.io.tmpdir"), "intentd-pulls-" + ProcessHandle.current().pid());
                    CheckoutTransfer.deleteTree(staging);
                    local = new PieceSource(staging);
                }
                l = local;
            }
        }
        return l;
    }

    /** Drops the snapshots local agent {@code agentId} serves (it is going away). */
    void forget(String agentId) {
        var l = local;
        if (l != null) {
            l.forget(agentId);
        }
    }

    /**
     * The working directory of local agent {@code agentId}; null when it has
     * none.
     */
    private Path agentRoot(String ws) {
        var w = agents.store.tx(db -> agents.store.findWorkspace(db, ws)).orElse(null);
        return w == null ? null : GitService.worktreePath(w);
    }

    /**
     * One piece of {@code read.path} in the checkout of {@code from}, an agent
     * of {@code ws}, for {@code caller}.
     */
    Piece piece(String ws, String caller, String from,
                PieceRequest read) {
        var s = agents.load(from);
        if (s == null || !s.workspaceId.equals(ws)) {
            throw CheckoutTransfer.refused("unknown-agent", from);
        }
        if (read.transferId() != null) {
            synchronized (opened) {
                long now = System.nanoTime();
                opened.values().removeIf(o -> now - o.used() >= CheckoutTransfer.SNAPSHOT_IDLE_TTL_MS * 1_000_000L);
                var o = opened.get(read.transferId());
                if (o == null
                        || !Objects.equals(o.caller(), caller)
                        || !o.from().equals(from)
                        || !o.path().equals(read.path())) {
                    throw CheckoutTransfer.refused("transfer-expired", "no live snapshot; pull again");
                }
                opened.put(read.transferId(), new Opened(caller, from, read.path(), now));
            }
        }
        var r = remote;
        Piece piece;
        if (r != null && r.isRemote(from)) {
            piece = r.read(from, read);
        } else {
            Path root = agentRoot(ws);
            if (root == null) {
                throw CheckoutTransfer.refused("source-unavailable", "the agent has no checkout");
            }
            piece = local().read(from, root, read);
        }
        long got;
        try {
            got = Base64.getDecoder().decode(piece.data()).length;
        } catch (IllegalArgumentException e) {
            got = 0;
        }
        synchronized (opened) {
            if (piece.offset() + got >= piece.size()) {
                opened.remove(piece.transferId());
            } else if (read.transferId() == null) {
                opened.put(piece.transferId(),
                        new Opened(caller, from, read.path(), System.nanoTime()));
            }
        }
        return piece;
    }

    /** {@code ws.file.pull} for a caller whose checkout is on this backend. */
    Map<String, Object> pullHere(String ws, String caller, String from,
            String path, String to) {
        Path dest = agentRoot(ws);
        if (dest == null) {
            throw RpcException.internal("workspace has no resolved filesystem root");
        }
        var r = remote;
        // Only a known local agent of this workspace shares this checkout; an unknown one fails at its first piece.
        var source = agents.load(from);
        boolean same = source != null
                && source.workspaceId.equals(ws)
                && (r == null || !r.isRemote(from));
        String[] openedId = new String[1];
        try {
            return CheckoutTransfer.pullInto(
                    dest,
                    to == null ? path : to,
                    same ? path : null,
                    CheckoutTransfer.MAX_PULL_BYTES,
                    (offset, transferId) -> {
                        var piece = piece(ws, caller, from, new PieceRequest(path, offset, CheckoutTransfer.MAX_PIECE_BYTES, transferId));
                        openedId[0] = piece.transferId();
                        return piece;
                    });
        } catch (RuntimeException e) {
            // A failed pull drops its snapshot here at once; a remote source's expires on its machine.
            if (openedId[0] != null) {
                synchronized (opened) {
                    opened.remove(openedId[0]);
                }
                var l = local;
                if (l != null) {
                    l.release(openedId[0]);
                }
            }
            throw e;
        }
    }

    /** {@code PullDataArgs} of a remote caller's {@code file.pullData}. */
    static PieceRequest pullDataRequest(Map<?, ?> a) {
        if (!(a.get("fromAgentId") instanceof String) || !(a.get("path") instanceof String path)) {
            throw RpcException.invalidParams("invalid params: file.pullData needs fromAgentId and path");
        }
        if (!(a.get("offset") instanceof Number off) || off.doubleValue() != Math.floor(off.doubleValue()) || off.longValue() < 0) {
            throw RpcException.invalidParams("invalid params: offset must be a non-negative integer");
        }
        if (!(a.get("length") instanceof Number len)
                || len.doubleValue() != Math.floor(len.doubleValue())
                || len.longValue() < 1
                || len.longValue() > CheckoutTransfer.MAX_PIECE_BYTES) {
            throw RpcException.invalidParams("invalid params: length must be 1 to " + CheckoutTransfer.MAX_PIECE_BYTES);
        }
        if (a.get("transferId") != null && !(a.get("transferId") instanceof String)) {
            throw RpcException.invalidParams("invalid params: transferId must be a string");
        }
        var transfer = (String) a.get("transferId");
        if ((transfer == null) != (off.longValue() == 0)) {
            throw CheckoutTransfer.mismatch(transfer == null ? "a piece past offset 0 needs its transferId" : "a transferId names only pieces past offset 0");
        }
        return new PieceRequest(path, off.longValue(), len.longValue(), transfer);
    }
}
