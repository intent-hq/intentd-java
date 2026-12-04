package dev.intentapp.intentd.event;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.event.EventBus.Subscription;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * {@code events.subscribe} and {@code events.unsubscribe} (protocol §6.1–6.2),
 * with the parameter rules of intentd's {@code parse_subscribe_params}. {@code
 * lossRecovery} is ignored, as on a server without the {@code
 * eventStreamRecovery} capability, so the ack never echoes it.
 */
public final class EventService {
    private final EventBus bus;

    public EventService(EventBus bus) {
        this.bus = bus;
    }

    public void register(Router router) {
        router.register("events.subscribe", this::subscribe);
        router.register("events.unsubscribe", this::unsubscribe);
        router.register("events.fence", this::fence);
    }

    private Map<String, Object> subscribe(Params p, Connection connection) {
        boolean lossRecovery = false;
        if (p.raw().containsKey("lossRecovery")) {
            if (!(p.raw().get("lossRecovery") instanceof Long v) || v != 1L) {
                throw RpcException.invalidParams("lossRecovery must be 1");
            }
            lossRecovery = true;
            if (p.raw().containsKey("workspaceId") && !(p.raw().get("workspaceId") instanceof String w && !w.isEmpty())) {
                throw RpcException.invalidParams("workspaceId must be a nonempty string");
            }
        }
        if (!(p.raw().get("eventTypes") instanceof List<?> requested) || requested.isEmpty()) {
            throw RpcException.invalidParams("eventTypes must be a non-empty array of event type strings");
        }
        var eventTypes = new ArrayList<String>();
        for (Object type : requested) {
            if (type instanceof String s) {
                eventTypes.add(s);
            }
        }
        // Not intentd: it checks for emptiness before dropping non-strings, so `[1]` subscribed
        // to every event type.
        if (eventTypes.isEmpty()) {
            throw RpcException.invalidParams("eventTypes must be a non-empty array of event type strings");
        }
        Object[] request = Router.requestId();
        if (lossRecovery && request != null && !(Boolean) request[0]) {
            // A notification cannot establish an acknowledged recovery lease.
            return Map.of();
        }
        Subscription subscription = bus.subscribe(connection, eventTypes, optString(p, "workspaceId"), optString(p, "replaceGroup"));
        subscription.lossRecovery = lossRecovery;
        Router.afterReply(subscription::start);
        if (lossRecovery) {
            var out = new LinkedHashMap<String, Object>();
            out.put("subscriptionId", subscription.id());
            out.put("lossRecovery", 1L);
            return out;
        }
        return Map.of("subscriptionId", subscription.id());
    }

    private Map<String, Object> unsubscribe(Params p, Connection connection) {
        if (!(p.raw().get("subscriptionId") instanceof String id) || id.isEmpty()) {
            throw RpcException.invalidParams("subscriptionId is required");
        }
        return Map.of("success", bus.unsubscribe(connection, id));
    }

    /**
     * {@code events.fence}: validates the lease set and queues the reply
     * behind every event already published to this connection; an invalid
     * set is {@code -32602 "Invalid recovery subscription set"}.
     */
    private Object fence(Params p, Connection connection) {
        Object[] request = Router.requestId();
        if (request == null || !(Boolean) request[0]) {
            return Router.NO_REPLY;
        }
        var ids = new ArrayList<String>();
        boolean shaped = p.raw().get("subscriptionIds") instanceof List<?> raw && !raw.isEmpty() && raw.size() <= 64;
        if (shaped) {
            for (Object o : (List<?>) p.raw().get("subscriptionIds")) {
                if (!(o instanceof String s) || s.isEmpty()) {
                    shaped = false;
                    break;
                }
                ids.add(s);
            }
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("subscriptionIds", ids);
        var frame = new LinkedHashMap<String, Object>();
        frame.put("jsonrpc", "2.0");
        frame.put("id", request[1]);
        frame.put("result", result);
        if (!shaped || !bus.fence(connection, ids, Json.write(frame))) {
            throw RpcException.invalidParams("Invalid recovery subscription set");
        }
        return Router.NO_REPLY;
    }

    /** intentd reads these leniently: a non-string value counts as absent. */
    private static String optString(Params p, String name) {
        return p.raw().get(name) instanceof String s ? s : null;
    }
}
