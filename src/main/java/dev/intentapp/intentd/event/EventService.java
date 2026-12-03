package dev.intentapp.intentd.event;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.event.EventBus.Subscription;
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
    }

    private Map<String, Object> subscribe(Params p, Connection connection) {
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
        Subscription subscription = bus.subscribe(connection, eventTypes, optString(p, "workspaceId"), optString(p, "replaceGroup"));
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", subscription.id());
    }

    private Map<String, Object> unsubscribe(Params p, Connection connection) {
        if (!(p.raw().get("subscriptionId") instanceof String id) || id.isEmpty()) {
            throw RpcException.invalidParams("subscriptionId is required");
        }
        return Map.of("success", bus.unsubscribe(connection, id));
    }

    /** intentd reads these leniently: a non-string value counts as absent. */
    private static String optString(Params p, String name) {
        return p.raw().get(name) instanceof String s ? s : null;
    }
}
