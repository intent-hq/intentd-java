package dev.intentapp.intentd.service;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.McpService.Fail;
import dev.intentapp.intentd.service.McpService.Kind;

/**
 * MCP 2026-07-28 Multi Round-Trip Request ({@code input_required}) elicitation
 * manager (intentd {@code mcp_elicitation.rs}, PROTOCOL §5.22.4 / §6.5).
 *
 * <p>Pending elicitations live strictly in daemon memory with a bounded 5-minute
 * TTL and are enabled only for interactive agent turns. Submitted form
 * {@code content} flows only into the retrying MCP {@code inputResponses}
 * payload and is never emitted on {@code mcp.elicitation:resolved} events.
 */
public final class McpElicitationService {
    static final int MAX_MRTR_ROUNDS = 5;
    static final Duration ELICITATION_TTL = Duration.ofSeconds(300);
    static final String EVENT_REQUESTED = "mcp.elicitation:requested";
    static final String EVENT_RESOLVED = "mcp.elicitation:resolved";

    private record Response(String action, Map<String, Object> content) {}

    private static final class PendingEntry {
        final String requestId;
        final String workspaceId;
        final String agentId;
        final String serverId;
        final String serverName;
        final String mode;
        final String message;
        final Object requestedSchema;
        final String url;
        final String createdAt;
        final String expiresAt;
        final long expiresAtNanos;
        final CompletableFuture<Response> future = new CompletableFuture<>();
        final AtomicBoolean resolvedEventSent = new AtomicBoolean(false);

        PendingEntry(
                String requestId,
                String workspaceId,
                String agentId,
                String serverId,
                String serverName,
                String mode,
                String message,
                Object requestedSchema,
                String url,
                String createdAt,
                String expiresAt,
                long expiresAtNanos) {
            this.requestId = requestId;
            this.workspaceId = workspaceId;
            this.agentId = agentId;
            this.serverId = serverId;
            this.serverName = serverName;
            this.mode = mode;
            this.message = message;
            this.requestedSchema = requestedSchema;
            this.url = url;
            this.createdAt = createdAt;
            this.expiresAt = expiresAt;
            this.expiresAtNanos = expiresAtNanos;
        }

        Map<String, Object> toWire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("requestId", requestId);
            m.put("workspaceId", workspaceId);
            m.put("agentId", agentId);
            m.put("serverId", serverId);
            m.put("serverName", serverName);
            m.put("mode", mode);
            m.put("message", message);
            m.put("createdAt", createdAt);
            m.put("expiresAt", expiresAt);
            if (requestedSchema != null) {
                m.put("requestedSchema", requestedSchema);
            }
            if (url != null) {
                m.put("url", url);
            }
            return m;
        }
    }

    private final EventBus events;
    private final Map<String, PendingEntry> pending = new ConcurrentHashMap<>();

    public McpElicitationService(EventBus events) {
        this.events = events;
    }

    public void register(Router router) {
        router.register("mcp.elicitation.list",
                (p, c) -> {
                    String ws = p.raw().get("workspaceId") instanceof String s && !s.isEmpty()
                            ? s
                            : null;
                    return list(ws);
                });
        router.register(
                "mcp.elicitation.respond",
                (p, c) -> {
                    String ws = requireStr(p, "workspaceId");
                    String requestId = requireStr(p, "requestId");
                    String action = requireStr(p, "action");
                    Object content = p.raw().get("content");
                    return respond(ws, requestId, action, content);
                });
    }

    private static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    public Map<String, Object> list(String workspaceId) {
        long nowNanos = System.nanoTime();
        var items = new ArrayList<PendingEntry>();
        for (PendingEntry e : pending.values()) {
            if (e.expiresAtNanos - nowNanos <= 0) {
                continue;
            }
            if (workspaceId != null && !workspaceId.equals(e.workspaceId)) {
                continue;
            }
            items.add(e);
        }
        items.sort(Comparator.comparing(e -> e.createdAt));
        var out = new ArrayList<Object>(items.size());
        for (PendingEntry e : items) {
            out.add(e.toWire());
        }
        var res = new LinkedHashMap<String, Object>();
        res.put("elicitations", out);
        return res;
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> respond(String workspaceId, String requestId, String action,
            Object content) {
        if (!List.of("accept", "decline", "cancel").contains(action)) {
            throw RpcException.invalidParams("invalid elicitation action `" + action + "`: expected accept, decline, or cancel");
        }
        Map<String, Object> normalizedContent = null;
        if (content != null) {
            if (!(content instanceof Map<?, ?> m)) {
                throw RpcException.invalidParams("elicitation content must be a JSON object");
            }
            normalizedContent = new LinkedHashMap<>((Map<String, Object>) m);
        }
        PendingEntry removed = removeIfWorkspaceMatches(workspaceId, requestId);
        if (removed == null) {
            throw RpcException.notFound("pending elicitation `" + requestId + "` not found");
        }
        removed.future.complete(new Response(action, normalizedContent));
        emitResolvedOnce(removed, action);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("requestId", requestId);
        return out;
    }

    private PendingEntry removeIfWorkspaceMatches(String workspaceId, String requestId) {
        synchronized (pending) {
            PendingEntry existing = pending.get(requestId);
            if (existing != null && workspaceId.equals(existing.workspaceId)) {
                pending.remove(requestId);
                return existing;
            }
            return null;
        }
    }

    private void emitRequested(String workspaceId, Map<String, Object> wire) {
        if (events == null) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", workspaceId);
        data.put("elicitation", wire);
        events.publishTransient(EVENT_REQUESTED, workspaceId, data);
    }

    private void emitResolvedOnce(PendingEntry entry, String action) {
        if (events == null || !entry.resolvedEventSent.compareAndSet(false, true)) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", entry.workspaceId);
        data.put("requestId", entry.requestId);
        data.put("action", action);
        events.publishTransient(EVENT_RESOLVED, entry.workspaceId, data);
    }

    public void cancelForWorkspace(String workspaceId) {
        cancelWhere(e -> workspaceId.equals(e.workspaceId));
    }

    public void cancelForAgent(String agentId) {
        cancelWhere(e -> agentId.equals(e.agentId));
    }

    public void cancelForServer(String serverId) {
        cancelWhere(e -> serverId.equals(e.serverId));
    }

    public void cancelForWorkspaceServer(String workspaceId, String serverId) {
        cancelWhere(e -> workspaceId.equals(e.workspaceId) && serverId.equals(e.serverId));
    }

    public void shutdown() {
        cancelWhere(e -> true);
    }

    private void cancelWhere(Predicate<PendingEntry> predicate) {
        var removed = new ArrayList<PendingEntry>();
        synchronized (pending) {
            var it = pending.entrySet().iterator();
            while (it.hasNext()) {
                var e = it.next().getValue();
                if (predicate.test(e)) {
                    removed.add(e);
                    it.remove();
                }
            }
        }
        for (PendingEntry e : removed) {
            e.future.cancel(true);
            emitResolvedOnce(e, "cancel");
        }
    }

    static String validateElicitationUrl(String raw) {
        String trimmed = raw.strip();
        URI uri;
        try {
            uri = URI.create(trimmed);
        } catch (IllegalArgumentException e) {
            throw McpService.internal("mcp elicitation url is not a valid URL");
        }
        String scheme = uri.getScheme();
        if (scheme == null
                || (!scheme.equalsIgnoreCase("http") && !scheme.equalsIgnoreCase("https"))
                || uri.getHost() == null) {
            throw McpService.internal("mcp elicitation url scheme `" + (scheme == null ? "" : scheme) + "` is not allowed");
        }
        return trimmed;
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> resolveMrtrRetryParams(
            Map<String, Object> baseParams,
            Object inputRequests,
            String requestState,
            String workspaceId,
            String agentId,
            String serverId,
            String serverName) {
        if (inputRequests == null && requestState == null) {
            throw McpService.internal("mcp input_required result missing both inputRequests and requestState");
        }
        var retryObj = new LinkedHashMap<String, Object>(baseParams);
        retryObj.remove("inputResponses");
        retryObj.remove("requestState");

        if (inputRequests != null) {
            if (!(inputRequests instanceof Map<?, ?> reqMap)) {
                throw McpService.internal("mcp input_required inputRequests must be an object");
            }
            var responses = new LinkedHashMap<String, Object>();
            for (var entry : reqMap.entrySet()) {
                String key = String.valueOf(entry.getKey());
                if (!(entry.getValue() instanceof Map<?, ?> reqObj)) {
                    throw McpService.internal("mcp inputRequest `" + key + "` must be an object");
                }
                if (!(reqObj.get("method") instanceof String method)) {
                    throw McpService.internal("mcp inputRequest `" + key + "` is missing a string method");
                }
                if (!"elicitation/create".equals(method)) {
                    throw new Fail(Kind.UNSUPPORTED, "mcp inputRequest `" + key + "` uses unsupported method `" + method + "`");
                }
                if (!(reqObj.get("params") instanceof Map<?, ?> params)) {
                    throw McpService.internal("mcp elicitation/create `" + key + "` is missing params object");
                }
                String mode = params.get("mode") instanceof String m ? m : "form";
                if (!"form".equals(mode) && !"url".equals(mode)) {
                    throw new Fail(Kind.UNSUPPORTED, "mcp elicitation/create `" + key + "` uses unsupported mode `" + mode + "`");
                }
                if (!(params.get("message") instanceof String message) || message.isEmpty()) {
                    throw McpService.internal("mcp elicitation/create `" + key + "` is missing message");
                }
                Object requestedSchema = "form".equals(mode) ? params.get("requestedSchema") : null;
                String url = null;
                if ("url".equals(mode)) {
                    if (!(params.get("url") instanceof String rawUrl)) {
                        throw McpService.internal("mcp url-mode elicitation `" + key + "` is missing url");
                    }
                    url = validateElicitationUrl(rawUrl);
                }

                String requestId = UUID.randomUUID().toString();
                Instant now = Instant.now();
                String createdAt = now.toString();
                String expiresAt = now.plus(ELICITATION_TTL).toString();
                long expiresAtNanos = System.nanoTime() + ELICITATION_TTL.toNanos();
                var pendingEntry = new PendingEntry(
                        requestId,
                        workspaceId,
                        agentId,
                        serverId,
                        serverName,
                        mode,
                        message,
                        requestedSchema,
                        url,
                        createdAt,
                        expiresAt,
                        expiresAtNanos);
                synchronized (pending) {
                    pending.put(requestId, pendingEntry);
                }
                emitRequested(workspaceId, pendingEntry.toWire());

                try {
                    Response resp = pendingEntry.future.get(ELICITATION_TTL.toMillis(), TimeUnit.MILLISECONDS);
                    var elicitResult = new LinkedHashMap<String, Object>();
                    elicitResult.put("action", resp.action());
                    if ("accept".equals(resp.action()) && resp.content() != null) {
                        elicitResult.put("content", resp.content());
                    }
                    responses.put(key, elicitResult);
                } catch (TimeoutException e) {
                    synchronized (pending) {
                        pending.remove(requestId);
                    }
                    emitResolvedOnce(pendingEntry, "timeout");
                    throw McpService.internal("mcp elicitation timed out");
                } catch (CancellationException | ExecutionException e) {
                    synchronized (pending) {
                        pending.remove(requestId);
                    }
                    emitResolvedOnce(pendingEntry, "cancel");
                    throw McpService.internal("mcp elicitation was cancelled before completion");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    synchronized (pending) {
                        pending.remove(requestId);
                    }
                    emitResolvedOnce(pendingEntry, "cancel");
                    throw McpService.internal("mcp elicitation was cancelled before completion");
                }
            }
            retryObj.put("inputResponses", responses);
        }

        if (requestState != null) {
            retryObj.put("requestState", requestState);
        }
        return retryObj;
    }
}
