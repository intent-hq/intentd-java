package dev.intentapp.intentd.event;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.service.Ids;

/**
 * In-process event bus behind {@code events.subscribe} (protocol §6). Events
 * are not persisted, so there is no replay: a subscriber sees only events
 * published after its subscription starts.
 */
public final class EventBus {
    /**
     * Per-connection backlog; beyond it events are dropped, as for a lagging
     * Rust receiver.
     */
    static final int QUEUE_LIMIT = 4096;

    private static final Logger LOG = System.getLogger("intentd.events");
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final Map<String, Object> SYSTEM_ACTOR = Map.of("type", "system", "id", "system", "name", "System");

    private final AtomicLong subscriptionCounter = new AtomicLong();
    private final Map<Connection, Subscriber> subscribers = new ConcurrentHashMap<>();

    /**
     * Publishes an event with the system actor, as intentd does for every
     * ported mutation.
     */
    public void publish(String type, String workspaceId, Map<String, Object> data) {
        var event = new LinkedHashMap<String, Object>();
        event.put("type", type);
        event.put("workspaceId", workspaceId);
        event.put("id", uuidV7());
        event.put("timestamp", Ids.now());
        event.put("actor", SYSTEM_ACTOR);
        event.put("data", data);
        for (Subscriber subscriber : subscribers.values()) {
            subscriber.offer(event);
        }
    }

    /**
     * Registers a paused subscription and returns it. Events that match before {@link
     * Subscription#start()} are held, so the caller can write its reply first.
     */
    public Subscription subscribe(Connection connection, List<String> eventTypes, String workspaceId,
            String replaceGroup) {
        Subscriber subscriber = subscribers.get(connection);
        if (subscriber == null) {
            var fresh = new Subscriber(connection);
            subscriber = subscribers.putIfAbsent(connection, fresh);
            if (subscriber == null) {
                subscriber = fresh;
                // Runs at once if the connection has already ended.
                connection.onClose(() -> {
                    subscribers.remove(connection);
                    fresh.stop();
                });
            } else {
                fresh.stop();
            }
        }
        if (replaceGroup != null) {
            subscriber.subscriptions.removeIf(s -> replaceGroup.equals(s.replaceGroup));
        }
        var subscription = new Subscription("ws-sub-" + subscriptionCounter.incrementAndGet(),
                List.copyOf(eventTypes), workspaceId, replaceGroup, subscriber);
        subscriber.subscriptions.add(subscription);
        return subscription;
    }

    /**
     * Removes one of this connection's subscriptions; {@code false} if it has
     * no such id.
     */
    public boolean unsubscribe(Connection connection, String subscriptionId) {
        Subscriber subscriber = subscribers.get(connection);
        return subscriber != null && subscriber.subscriptions.removeIf(s -> s.id.equals(subscriptionId));
    }

    /**
     * The intentd {@code event_type_matches} rule: {@code prefix:*} matches by
     * prefix, else exact.
     */
    static boolean typeMatches(String type, String pattern) {
        return pattern.endsWith(":*") ? type.startsWith(pattern.substring(0, pattern.length() - 1)) : type.equals(pattern);
    }

    /** An RFC 9562 version 7 UUID, the format of intentd event ids. */
    static String uuidV7() {
        byte[] b = new byte[16];
        RANDOM.nextBytes(b);
        long millis = System.currentTimeMillis();
        for (int i = 0; i < 6; i++) {
            b[i] = (byte) (millis >>> (40 - 8 * i));
        }
        b[6] = (byte) ((b[6] & 0x0F) | 0x70);
        b[8] = (byte) ((b[8] & 0x3F) | 0x80);
        var hex = new StringBuilder(36);
        for (int i = 0; i < 16; i++) {
            if (i == 4
                    || i == 6
                    || i == 8
                    || i == 10) {
                hex.append('-');
            }
            hex.append(Character.forDigit((b[i] >> 4) & 0xF, 16)).append(Character.forDigit(b[i] & 0xF, 16));
        }
        return hex.toString();
    }

    /** One {@code events.subscribe} registration. */
    public static final class Subscription {
        private final String id;
        private final List<String> eventTypes;
        private final String workspaceId;
        private final String replaceGroup;
        private final Subscriber subscriber;
        private final List<String> held = new ArrayList<>();
        private boolean started;

        Subscription(String id, List<String> eventTypes, String workspaceId,
                     String replaceGroup, Subscriber subscriber) {
            this.id = id;
            this.eventTypes = eventTypes;
            this.workspaceId = workspaceId;
            this.replaceGroup = replaceGroup;
            this.subscriber = subscriber;
        }

        public String id() {
            return id;
        }

        /** Releases held events and delivers later ones as they are published. */
        public synchronized void start() {
            started = true;
            held.forEach(subscriber::enqueue);
            held.clear();
        }

        boolean matches(Map<String, Object> event) {
            if (workspaceId != null && !workspaceId.equals(event.get("workspaceId"))) {
                return false;
            }
            // intentd quirk kept for parity: when no requested type is a string, the type filter is
            // empty and matches every type.
            String type = (String) event.get("type");
            return eventTypes.isEmpty() || eventTypes.stream().anyMatch(p -> typeMatches(type, p));
        }

        synchronized void deliver(Map<String, Object> event) {
            var params = new LinkedHashMap<String, Object>();
            params.put("subscriptionId", id);
            params.put("event", event);
            var frame = new LinkedHashMap<String, Object>();
            frame.put("jsonrpc", "2.0");
            frame.put("method", "events.event");
            frame.put("params", params);
            String text = Json.write(frame);
            if (started) {
                subscriber.enqueue(text);
            } else if (held.size() < QUEUE_LIMIT) {
                held.add(text);
            }
        }
    }

    /** A connection's subscriptions and its single, ordered writer. */
    static final class Subscriber {
        final List<Subscription> subscriptions = new CopyOnWriteArrayList<>();
        private final LinkedBlockingQueue<String> queue = new LinkedBlockingQueue<>(QUEUE_LIMIT);
        private final Thread writer;
        private boolean warned;

        Subscriber(Connection connection) {
            writer = Thread.ofVirtual()
                    .name("event-writer")
                    .start(() -> {
                        try {
                            while (true) {
                                connection.send(queue.take());
                            }
                        } catch (InterruptedException e) {
                            // Connection closed.
                        }
                    });
        }

        void offer(Map<String, Object> event) {
            for (Subscription s : subscriptions) {
                if (s.matches(event)) {
                    s.deliver(event);
                }
            }
        }

        void enqueue(String frame) {
            if (!queue.offer(frame) && !warned) {
                warned = true;
                LOG.log(Level.WARNING, "event backlog over " + QUEUE_LIMIT + "; dropping events for a slow subscriber");
            }
        }

        void stop() {
            writer.interrupt();
        }
    }
}
