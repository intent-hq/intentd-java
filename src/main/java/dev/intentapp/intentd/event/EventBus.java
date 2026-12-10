package dev.intentapp.intentd.event;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.JsonWritable;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.service.Ids;
import dev.intentapp.intentd.store.Store;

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

    /**
     * The 5,000 ms deadline for a loss barrier or fence reply
     * (event-stream-recovery).
     */
    static final long LOSS_DEADLINE_NANOS = 5_000_000_000L;

    private static final Logger LOG = System.getLogger("intentd.events");
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final Map<String, Object> SYSTEM_ACTOR = systemActor();

    private static Map<String, Object> systemActor() {
        var m = new LinkedHashMap<String, Object>();
        m.put("type", "system");
        m.put("id", "system");
        m.put("name", "System");
        return Collections.unmodifiableMap(m);
    }

    /**
     * Event types intentd broadcasts without storing ({@code
     * publish_event_transient}).
     */
    private static final Set<String> TRANSIENT = Set.of("line-attribution:updated");

    private volatile Store store;

    /**
     * Store every non-transient event in the {@code event} table before it
     * is delivered, as intentd's bus does.
     */
    public void persistTo(Store store) {
        this.store = store;
    }

    private final AtomicLong subscriptionCounter = new AtomicLong();
    private final Map<Connection, Subscriber> subscribers = new ConcurrentHashMap<>();

    /**
     * Publishes an event with the system actor, as intentd does for every
     * ported mutation.
     */
    public void publish(String type, String workspaceId, Map<String, Object> data) {
        publish(type, workspaceId, data, false);
    }

    /** Deliver without storing (intentd's {@code publish_event_transient}). */
    public void publishTransient(String type, String workspaceId, Map<String, Object> data) {
        publish(type, workspaceId, data, true);
    }

    /** An agent's event: the system actor and the agent id as {@code sessionId}. */
    public void publishSession(String type, String workspaceId, String sessionId,
            Map<String, Object> data) {
        publish(type, workspaceId, sessionId, data, false);
    }

    private void publish(String type, String workspaceId, Map<String, Object> data,
                         boolean transientOnly) {
        publish(type, workspaceId, null, data, transientOnly);
    }

    /**
     * intentd's {@code publish_agent_event}: the {@code {type: "agent", id}}
     * actor and the agent id as {@code sessionId}; the stream firehose
     * ({@code chat:stream:delta}, {@code agent:stream:activity}) is delivered
     * without being stored.
     */
    public void publishAgent(String type, String workspaceId, String agentId,
            Map<String, Object> data) {
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "agent");
        actor.put("id", agentId);
        boolean firehose = type.equals("chat:stream:delta") || type.equals("agent:stream:activity");
        publish(type, workspaceId, actor, agentId, data, firehose);
    }

    /** An event attributed to {@code actor} (an agent's own side effects). */
    public void publishAs(String type, String workspaceId, Map<String, Object> actor,
                          String sessionId, Map<String, Object> data) {
        publish(type, workspaceId, actor, sessionId, data, false);
    }

    private void publish(String type, String workspaceId, String sessionId,
                         Map<String, Object> data, boolean transientOnly) {
        publish(type, workspaceId, SYSTEM_ACTOR, sessionId, data, transientOnly);
    }

    private void publish(String type, String workspaceId, Map<String, Object> actor,
                         String sessionId, Map<String, Object> data, boolean transientOnly) {
        publishAttributed(type, workspaceId, attributeToCaller(actor), sessionId, null,
                data, transientOnly);
    }

    /**
     * An event with {@code actor} and event-level {@code metadata} (stored, not
     * sent).
     */
    public void publishWithMetadata(String type, String workspaceId, Map<String, Object> actor,
            Map<String, Object> metadata, Map<String, Object> data) {
        publishAttributed(type, workspaceId, actor, null, metadata, data,
                false);
    }

    /**
     * An agent-actored event with event-level {@code metadata} (stored, not
     * sent).
     */
    public void publishAgentWithMetadata(String type, String workspaceId, String agentId,
            Map<String, Object> metadata, Map<String, Object> data) {
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "agent");
        actor.put("id", agentId);
        publishAttributed(type, workspaceId, actor, agentId, metadata, data,
                false);
    }

    /** The note / task event projection ({@code publish_note_and_task_changes}). */
    public interface NoteEventHook {
        boolean handles(String type);

        void forget(String workspaceId);

        void publish(String type, String workspaceId, Map<String, Object> data,
                     Runnable source, EventBus bus);
    }

    private volatile NoteEventHook noteHook;

    public void useNoteEventHook(NoteEventHook hook) {
        this.noteHook = hook;
    }

    private void publishAttributed(
            String type,
            String workspaceId,
            Map<String, Object> actor,
            String sessionId,
            Map<String, Object> metadata,
            Map<String, Object> data,
            boolean transientOnly) {
        var hook = noteHook;
        if (hook != null && workspaceId != null && !transientOnly) {
            if (type.equals("workspace:deleted")) {
                hook.forget(workspaceId);
            } else if (hook.handles(type)) {
                var copy = new LinkedHashMap<String, Object>(data);
                hook.publish(
                        type,
                        workspaceId,
                        copy,
                        () -> publishAttributedRaw(type, workspaceId, actor, sessionId, metadata, copy,
                                transientOnly),
                        this);
                return;
            }
        }
        publishAttributedRaw(type, workspaceId, actor, sessionId, metadata, data,
                transientOnly);
    }

    private void publishAttributedRaw(
            String type,
            String workspaceId,
            Map<String, Object> actor,
            String sessionId,
            Map<String, Object> metadata,
            Map<String, Object> data,
            boolean transientOnly) {
        var event = new LinkedHashMap<String, Object>();
        event.put("type", type);
        event.put("workspaceId", workspaceId);
        event.put("id", uuidV7());
        event.put("timestamp", Ids.now());
        event.put("actor", actor);
        if (sessionId != null) {
            event.put("sessionId", sessionId);
        }
        if (metadata != null) {
            event.put("metadata", metadata);
        }
        event.put("data", data);
        // is_transient_file_event: only agent-attributed file changes are stored; watcher-observed
        // ones are broadcast only.
        boolean transientFile = type.startsWith("file:") && !(actor != null && "agent".equals(actor.get("type")));
        if (store != null
                && !TRANSIENT.contains(type)
                && !transientOnly
                && !transientFile) {
            store.tx(db -> {
                store.insertEvent(
                        db,
                        (String) event.get("id"),
                        workspaceId,
                        (String) event.get("timestamp"),
                        type,
                        actor,
                        sessionId,
                        metadata,
                        data);
                return null;
            });
        }
        var v = visibility;
        var g = guestVisibility;
        boolean desktop = v != null && type.startsWith("desktop:");
        for (var entry : subscribers.entrySet()) {
            Connection c = entry.getKey();
            if ((!desktop || v.test(c, event))
                    && (g == null || c.principalId() == null || g.test(c, event))) {
                entry.getValue().offer(event);
            }
        }
        boolean agentVisible = !CHANNEL_ONLY.contains(type) && !type.equals("presence:changed") && !type.startsWith("desktop:");
        for (var listener : agentVisible ? listeners : List.<Consumer<Map<String, Object>>>of()) {
            try {
                listener.accept(event);
            } catch (RuntimeException e) {
                // a listener must not break publishing
            }
        }
    }

    private final List<Consumer<Map<String, Object>>> listeners = new CopyOnWriteArrayList<>();

    private volatile BiPredicate<Connection, Map<String, Object>> visibility;

    /** Event types delivered only to §6.9 channel subscriptions. */
    static final Set<Object> CHANNEL_ONLY = Set.of("note:presence", "presence:focus-invalidated");

    /**
     * intentd's {@code desktop::event_visible}: a {@code desktop:*} event goes
     * only to connections the predicate admits.
     */
    public void useVisibility(BiPredicate<Connection, Map<String, Object>> visibility) {
        this.visibility = visibility;
    }

    private volatile BiPredicate<Connection, Map<String, Object>> guestVisibility;

    /**
     * Multiplayer: what a credentialed (non-administrator) connection may
     * receive (the collaborator event allowlist and workspace membership).
     */
    public void useGuestVisibility(BiPredicate<Connection, Map<String, Object>> visibility) {
        this.guestVisibility = visibility;
    }

    /**
     * An in-process listener for every published event (the daemon's own bus
     * subscriptions: event-subscription delivery). It runs on the publishing
     * thread, so it must hand work off. Returns the remover.
     */
    public Runnable listen(Consumer<Map<String, Object>> listener) {
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    /**
     * Registers a paused subscription and returns it. Events that match before {@link
     * Subscription#start()} are held, so the caller can write its reply first.
     */
    public Subscription subscribe(Connection connection, List<String> eventTypes, String workspaceId,
            String replaceGroup) {
        return subscribe(connection, eventTypes, workspaceId, replaceGroup, null, null);
    }

    /**
     * A snapshot+delta channel (§6.9): like {@link #subscribe}, but {@link
     * Subscription#start()} first queues {@code initial} (the seq-0 snapshot),
     * and each matching event becomes {@code frameFor(event)} (null: no frame).
     * Both run on the connection's writer, in order, so a delta re-reads its
     * entity after the snapshot, as intentd's forwarder does.
     */
    public Subscription subscribeChannel(Connection connection, List<String> eventTypes, String workspaceId,
            String replaceGroup, Supplier<String> initial, Function<Map<String, Object>, String> frameFor) {
        return subscribe(connection, eventTypes, workspaceId, replaceGroup, initial, frameFor);
    }

    /**
     * {@link #subscribeChannel} with lag recovery: when one of its frames is
     * dropped for a full queue, the subscription stops queueing deltas and,
     * once there is room, queues {@code recover} (a fresh snapshot at the next
     * seq) instead (intentd's chat-channel lag self-heal).
     */
    public Subscription subscribeChannel(
            Connection connection,
            List<String> eventTypes,
            String workspaceId,
            String replaceGroup,
            Supplier<String> initial,
            Function<Map<String, Object>, String> frameFor,
            Supplier<String> recover) {
        var s = subscribe(connection, eventTypes, workspaceId, replaceGroup, initial, frameFor);
        s.recover = recover;
        return s;
    }

    private Subscription subscribe(Connection connection, List<String> eventTypes, String workspaceId,
            String replaceGroup, Supplier<String> initial, Function<Map<String, Object>, String> frameFor) {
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
        var subscription = new Subscription("ws-sub-" + subscriptionCounter.incrementAndGet(), List.copyOf(eventTypes), workspaceId, replaceGroup,
                subscriber, initial, frameFor);
        subscriber.subscriptions.add(subscription);
        return subscription;
    }

    /**
     * {@code events.fence}: when every id names a live, started {@code
     * lossRecovery} lease of this connection (1-64 distinct ids), queues
     * {@code reply} behind everything already published to the connection
     * and returns true; otherwise false.
     */
    public boolean fence(Connection connection, List<String> ids, String reply) {
        Subscriber subscriber = subscribers.get(connection);
        if (subscriber == null
                || ids.isEmpty()
                || ids.size() > 64
                || new HashSet<>(ids).size() != ids.size()) {
            return false;
        }
        for (String id : ids) {
            boolean ok = false;
            for (Subscription s : subscriber.subscriptions) {
                if (s.id.equals(id) && s.lossRecovery && s.started) {
                    ok = true;
                }
            }
            if (!ok) {
                return false;
            }
        }
        subscriber.enqueueControl(reply);
        return true;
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

    /**
     * {@code attribute_to_caller}: inside a wire request, a non-agent actor
     * becomes the bound principal {@code {type: "user", id, name}}; the name
     * is the login, else the display name, else the id.
     */
    private Map<String, Object> attributeToCaller(Map<String, Object> actor) {
        String principalId = Caller.principalId();
        if (principalId == null || "agent".equals(actor.get("type"))) {
            return actor;
        }
        var user = new LinkedHashMap<String, Object>();
        user.put("type", "user");
        user.put("id", principalId);
        user.put("name", attributionName(principalId));
        return user;
    }

    /** {@code ATTRIBUTION_NAME_TTL}. */
    private static final long ATTRIBUTION_NAME_TTL_NANOS = 2_000_000_000L;

    private record CachedName(long loadedAt, String name) {}

    private final Map<String, CachedName> attributionNames = new ConcurrentHashMap<>();

    /**
     * {@code principal_attribution_name}, reused for 2 s; the id when the
     * principal cannot be read.
     */
    private String attributionName(String principalId) {
        long now = System.nanoTime();
        CachedName cached = attributionNames.get(principalId);
        if (cached != null && now - cached.loadedAt() < ATTRIBUTION_NAME_TTL_NANOS) {
            return cached.name();
        }
        Map<String, Object> p;
        try {
            p = store == null ? null : store.principal(principalId);
        } catch (RuntimeException e) {
            p = null;
        }
        if (p == null) {
            return principalId;
        }
        String name = p.get("login") instanceof String login
                ? login
                : p.get("display_name") instanceof String display ? display : principalId;
        attributionNames.put(principalId, new CachedName(now, name));
        return name;
    }

    /** An RFC 9562 version 7 UUID, the format of intentd event ids. */
    public static String uuidV7() {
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
        private final Supplier<String> initial;
        private final Function<Map<String, Object>, String> frameFor;
        private final List<Supplier<Object>> held = new ArrayList<>();
        private boolean started;

        /** {@code lossRecovery: 1}: this lease receives {@code events.lost} barriers. */
        boolean lossRecovery;

        /** A channel's lag recovery (a fresh snapshot frame), or null. */
        Supplier<String> recover;

        /**
         * A frame of this channel was dropped: the recovery snapshot is still
         * to be queued.
         */
        volatile boolean recoverPending;

        /**
         * Conflatable frames still waiting in the queue, by key (intentd {@code
         * conflate.rs}).
         */
        private final Map<String, Pending> pending = new HashMap<>();

        long generation;
        boolean lossPending;

        Subscription(
                String id,
                List<String> eventTypes,
                String workspaceId,
                String replaceGroup,
                Subscriber subscriber,
                Supplier<String> initial,
                Function<Map<String, Object>, String> frameFor) {
            this.id = id;
            this.eventTypes = eventTypes;
            this.workspaceId = workspaceId;
            this.replaceGroup = replaceGroup;
            this.subscriber = subscriber;
            this.initial = initial;
            this.frameFor = frameFor;
        }

        public String id() {
            return id;
        }

        /** Whether the subscription is still registered on its connection. */
        public boolean live() {
            return subscriber.subscriptions.contains(this);
        }

        /**
         * Queues the initial frame, if any, then the held events, and delivers
         * later ones as published.
         */
        public synchronized void start() {
            started = true;
            if (initial != null) {
                subscriber.enqueue(live(initial));
            }
            held.forEach(subscriber::enqueue);
            held.clear();
        }

        /**
         * A frame that is skipped if this subscription was removed before the
         * writer reached it.
         */
        Supplier<Object> live(Supplier<?> frame) {
            return () -> subscriber.subscriptions.contains(this) ? frame.get() : null;
        }

        /**
         * {@code build_event_notification}: streams {@code events.event}
         * directly to UTF-8 bytes without allocating outer {@code Map}s.
         */
        private byte[] eventFrameUtf8(Map<String, Object> event) {
            return Json.writeUtf8((JsonWritable) out -> out.raw("{\"jsonrpc\":\"2.0\",\"method\":\"events.event\",\"params\":{\"subscriptionId\":")
                    .string(id)
                    .raw(",\"event\":{\"type\":")
                    .value(event.get("type"))
                    .raw(",\"workspaceId\":")
                    .value(event.get("workspaceId"))
                    .raw(",\"id\":")
                    .value(event.get("id"))
                    .raw(",\"timestamp\":")
                    .value(event.get("timestamp"))
                    .raw(",\"actor\":")
                    .value(event.get("actor"))
                    .raw(",\"data\":")
                    .value(event.get("data"))
                    .raw("}}}"));
        }

        boolean matches(Map<String, Object> event) {
            if (workspaceId != null && !workspaceId.equals(event.get("workspaceId"))) {
                return false;
            }
            // Channel-only types (note:presence, the person-focus invalidation) never reach a
            // firehose subscription.
            if (frameFor == null && CHANNEL_ONLY.contains(event.get("type"))) {
                return false;
            }
            // intentd quirk kept for parity: when no requested type is a string, the type filter is
            // empty and matches every type.
            String type = (String) event.get("type");
            return eventTypes.isEmpty() || eventTypes.stream().anyMatch(p -> typeMatches(type, p));
        }

        synchronized void deliver(Map<String, Object> event) {
            if (recoverPending) {
                // The coming snapshot supersedes every event until it is queued.
                tryRecover();
                return;
            }
            Supplier<Object> frame;
            if (frameFor == null) {
                String key = conflationKey(event);
                if (key == null) {
                    // A barrier: later same-key frames start new entries, so nothing moves past it.
                    pending.clear();
                } else if (started) {
                    Pending p = pending.get(key);
                    if (p != null && p.merge(event)) {
                        return;
                    }
                    var fresh = new Pending(key, event);
                    pending.put(key, fresh);
                    if (!subscriber.enqueue(live(fresh))) {
                        pending.remove(key, fresh);
                    }
                    return;
                }
                byte[] utf8 = eventFrameUtf8(event);
                frame = live(() -> utf8);
            } else {
                frame = live(() -> frameFor.apply(event));
            }
            if (started) {
                if (!subscriber.enqueue(frame) && recover != null) {
                    recoverPending = true;
                    subscriber.recoveryPending = true;
                }
            } else if (held.size() < QUEUE_LIMIT) {
                held.add(frame);
            }
        }

        /** Queues the recovery snapshot when there is room; true once queued. */
        synchronized boolean tryRecover() {
            if (!recoverPending) {
                return true;
            }
            if (subscriber.enqueue(live(recover))) {
                recoverPending = false;
                return true;
            }
            return false;
        }

        /**
         * {@code conflate::event_key}: {@code agent:stream:activity} per agent,
         * {@code terminal:data} per terminal, {@code file:*} per path; null for
         * every other type (a barrier).
         */
        static String conflationKey(Map<String, Object> event) {
            Object type = event.get("type");
            Object data = event.get("data");
            if (!(type instanceof String t) || !(data instanceof Map<?, ?> d)) {
                return null;
            }
            if (t.equals("agent:stream:activity")) {
                Object agent = event.get("sessionId") != null ? event.get("sessionId") : d.get("agentId");
                return agent instanceof String a ? "a\u0000" + a : null;
            }
            if (t.equals("terminal:data")) {
                return d.get("terminalId") instanceof String term ? "t\u0000" + event.get("workspaceId") + "\u0000" + term : null;
            }
            if (t.startsWith("file:")) {
                return d.get("path") instanceof String path ? "f\u0000"
                        + event.get("workspaceId")
                        + "\u0000"
                        + t
                        + "\u0000"
                        + path
                        : null;
            }
            return null;
        }

        /**
         * One conflatable frame waiting in the queue. Same-key arrivals merge into
         * it until the writer takes it: latest wins, except {@code terminal:data},
         * whose adjacent chunks of the same boot are concatenated (up to 256
         * KiB); a non-adjacent chunk starts a new entry. Nothing is dropped.
         */
        private final class Pending implements Supplier<Object> {
            static final int TERMINAL_CAP = 256 * 1024;
            private final String key;
            private Map<String, Object> event;
            private boolean taken;

            Pending(String key, Map<String, Object> event) {
                this.key = key;
                this.event = event;
            }

            synchronized boolean merge(Map<String, Object> newer) {
                if (taken) {
                    return false;
                }
                if ("terminal:data".equals(newer.get("type"))) {
                    var a = (Map<?, ?>) event.get("data");
                    var b = (Map<?, ?>) newer.get("data");
                    if (!(a.get("chunk") instanceof String ca) || !(b.get("chunk") instanceof String cb)) {
                        return false;
                    }
                    boolean positioned = a.get("endOffset") != null || b.get("startOffset") != null;
                    if (positioned && (!Objects.equals(a.get("daemonBootId"), b.get("daemonBootId")) || !Objects.equals(a.get("endOffset"), b.get("startOffset")))) {
                        return false;
                    }
                    byte[] x = Base64.getDecoder().decode(ca);
                    byte[] y = Base64.getDecoder().decode(cb);
                    if (x.length + y.length > TERMINAL_CAP) {
                        return false;
                    }
                    byte[] joined = Arrays.copyOf(x, x.length + y.length);
                    System.arraycopy(y, 0, joined, x.length, y.length);
                    var data = new LinkedHashMap<String, Object>();
                    ((Map<?, ?>) newer.get("data")).forEach((k, v) -> data.put((String) k, v));
                    data.put("chunk", Base64.getEncoder().encodeToString(joined));
                    if (a.get("startOffset") != null) {
                        data.put("startOffset", a.get("startOffset"));
                    }
                    var merged = new LinkedHashMap<String, Object>(event);
                    merged.put("data", data);
                    event = merged;
                    return true;
                }
                event = newer;
                return true;
            }

            @Override
            public Object get() {
                Map<String, Object> e;
                synchronized (this) {
                    taken = true;
                    e = event;
                }
                synchronized (Subscription.this) {
                    pending.remove(key, this);
                }
                return eventFrameUtf8(e);
            }
        }
    }

    /** A connection's subscriptions and its single, ordered writer. */
    static final class Subscriber {
        final List<Subscription> subscriptions = new CopyOnWriteArrayList<>();
        private final LinkedBlockingQueue<Supplier<Object>> queue = new LinkedBlockingQueue<>(QUEUE_LIMIT);
        private final Thread writer;
        private boolean warned;
        private final Connection connection;
        private long lossAt = -1;
        private volatile boolean lossPending;

        Subscriber(Connection connection) {
            this.connection = connection;
            writer = Thread.ofVirtual()
                    .name("event-writer")
                    .start(() -> {
                        try {
                            while (true) {
                                Supplier<Object> next = queue.take();
                                Object frame;
                                try {
                                    frame = next.get();
                                } catch (RuntimeException e) {
                                    LOG.log(Level.WARNING, "dropping a subscription frame: " + e.getMessage());
                                    continue;
                                }
                                if (frame instanceof byte[] utf8) {
                                    connection.sendUtf8(utf8);
                                } else if (frame instanceof String text) {
                                    if (text.indexOf('\u0000') < 0) {
                                        connection.send(text);
                                    } else {
                                        // A channel may hand several frames at once, separated by NUL
                                        // (never present in serialized JSON).
                                        for (String part : text.split("\u0000")) {
                                            connection.send(part);
                                        }
                                    }
                                }
                                if (lossPending) {
                                    synchronized (this) {
                                        flushLosses();
                                    }
                                }
                                if (recoveryPending && queue.remainingCapacity() > QUEUE_LIMIT / 4) {
                                    retryRecoveries();
                                }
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

        /**
         * Queues a frame. A full queue drops it and marks a loss on every
         * {@code lossRecovery} subscription of the connection; the {@code
         * events.lost} barriers go out, in order, before the next frame.
         */
        synchronized boolean enqueue(Supplier<Object> frame) {
            if (lossPending && !flushLosses()) {
                markLoss();
                return false;
            }
            if (!queue.offer(frame)) {
                if (!warned) {
                    warned = true;
                    LOG.log(Level.WARNING, "event backlog over " + QUEUE_LIMIT + "; dropping events for a slow subscriber");
                }
                markLoss();
                return false;
            }
            return true;
        }

        /** A channel subscription still owes its lag-recovery snapshot. */
        volatile boolean recoveryPending;

        /** The writer retries pending recoveries as the queue drains. */
        private void retryRecoveries() {
            boolean all = true;
            for (Subscription s : subscriptions) {
                if (s.recoverPending && !s.tryRecover()) {
                    all = false;
                }
            }
            if (all) {
                recoveryPending = false;
            }
        }

        private void markLoss() {
            boolean any = false;
            for (Subscription s : subscriptions) {
                if (s.lossRecovery) {
                    s.lossPending = true;
                    any = true;
                }
            }
            if (!any) {
                return;
            }
            lossPending = true;
            if (lossAt < 0) {
                lossAt = System.nanoTime();
            } else if (System.nanoTime() - lossAt > LOSS_DEADLINE_NANOS) {
                // The barrier could not be delivered in time: close the connection.
                connection.close();
            }
        }

        /**
         * Queues each pending {@code events.lost} barrier; false when the queue
         * is still full.
         */
        private boolean flushLosses() {
            for (Subscription s : subscriptions) {
                if (s.lossRecovery && s.lossPending) {
                    long generation = s.generation + 1;
                    var params = new LinkedHashMap<String, Object>();
                    params.put("subscriptionId", s.id);
                    params.put("generation", Long.toUnsignedString(generation));
                    var scope = new LinkedHashMap<String, Object>();
                    scope.put("workspaceId", s.workspaceId);
                    params.put("scope", scope);
                    var frame = new LinkedHashMap<String, Object>();
                    frame.put("jsonrpc", "2.0");
                    frame.put("method", "events.lost");
                    frame.put("params", params);
                    String text = Json.write(frame);
                    if (!queue.offer(s.live(() -> text))) {
                        if (System.nanoTime() - lossAt > LOSS_DEADLINE_NANOS) {
                            connection.close();
                        }
                        return false;
                    }
                    s.generation = generation;
                    s.lossPending = false;
                }
            }
            lossPending = false;
            lossAt = -1;
            return true;
        }

        /**
         * Queues a frame that must not be dropped (a fence reply); closes after
         * the deadline.
         */
        void enqueueControl(String text) {
            synchronized (this) {
                if (lossPending) {
                    flushLosses();
                }
            }
            try {
                if (!queue.offer(() -> text, LOSS_DEADLINE_NANOS, TimeUnit.NANOSECONDS)) {
                    connection.close();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        void stop() {
            writer.interrupt();
        }
    }
}
