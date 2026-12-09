package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * The owner's capture of this daemon's {@code /node/link} frames, as a backend
 * and as a machine (intent-core {@code link_traffic.rs}; nodes.md "Link
 * traffic capture"). Off by default; while on, links hand each frame to a
 * bounded queue without waiting (a full queue drops it and counts it), a
 * collector renders batches (at most 100 records per 250 ms), masks secrets
 * and keeps at most 2000 records, and every batch is published as the
 * transient, owner-only {@code remoteLinkTraffic:records} event.
 */
public final class LinkTraffic {
    static final int MAX_RECORDS = 2000;
    static final int MAX_PAYLOAD_BYTES = 64 * 1024;
    static final int SNAPSHOT_DEFAULT_LIMIT = 500;
    static final int SNAPSHOT_MAX_LIMIT = 2000;
    static final int SNAPSHOT_MAX_BYTES = 448 * 1024;
    private static final int QUEUE = 1024;
    private static final long QUEUE_BYTES = 16L * 1024 * 1024;
    private static final int LIGHT_BYTES = 1024;
    private static final int FIELD_BYTES = 96;
    private static final int SUMMARY_BYTES = 200;
    private static final int BATCH_MAX = 100;
    private static final long BATCH_WINDOW_MS = 250;
    private static final int SEQ_BYTES = 28;
    static final String MASK = "***";

    /**
     * The other end of a link: {@code kind} {@code "machine"} on a backend,
     * {@code "backend"} on a machine.
     */
    public record Peer(String kind, String id, String name) {
        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("kind", kind);
            m.put("id", id);
            if (name != null) {
                m.put("name", name);
            }
            return m;
        }
    }

    private record Captured(
            Instant at,
            Peer peer,
            String direction,
            Map<String, Object> body,
            boolean light,
            boolean truncated,
            int bytes,
            int cost) {}

    private record Kept(long seq, Map<String, Object> record, int size) {}

    private final class Session {
        final long epoch;
        final String startedAt;
        final LinkedBlockingQueue<Captured> queue = new LinkedBlockingQueue<>(QUEUE);
        final AtomicLong queued = new AtomicLong();
        final ArrayDeque<Kept> records = new ArrayDeque<>();
        long nextSeq = 1;
        long evicted;
        long dropped;
        long oversized;

        Session(long epoch, String startedAt) {
            this.epoch = epoch;
            this.startedAt = startedAt;
        }
    }

    private volatile boolean active;
    private volatile boolean payloads = true;
    private final Object state = new Object();

    /**
     * Held from reading a batch's status until it is published, so batches go
     * out in state order. Taken before {@code state}.
     */
    private final Object publishing = new Object();

    private Session session;
    private long epochs;
    private Instant lastStart;
    private volatile Consumer<Map<String, Object>> sink;

    /** Where batches go (the {@code remoteLinkTraffic:records} event). */
    public void useSink(Consumer<Map<String, Object>> sink) {
        this.sink = sink;
    }

    public boolean isActive() {
        return active;
    }

    /**
     * Turns capture on, or while on only updates {@code payloads}; the status
     * is also published with no records.
     */
    public Map<String, Object> start(boolean withPayloads) {
        synchronized (publishing) {
            Map<String, Object> status;
            synchronized (state) {
                payloads = withPayloads;
                if (session == null) {
                    epochs++;
                    Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
                    if (lastStart != null && !lastStart.isBefore(now)) {
                        now = lastStart.plusMillis(1);
                    }
                    lastStart = now;
                    var s = new Session(epochs, iso(now));
                    session = s;
                    active = true;
                    Thread.ofVirtual()
                            .name("link-traffic-" + s.epoch)
                            .start(() -> collect(s));
                }
                status = statusOf();
            }
            publish(List.of(), status);
            return status;
        }
    }

    /** Turns capture off and clears it; a no-op while off. */
    public Map<String, Object> stop() {
        synchronized (publishing) {
            boolean wasOn;
            Map<String, Object> status;
            synchronized (state) {
                active = false;
                wasOn = session != null;
                session = null;
                payloads = true;
                status = statusOf();
            }
            if (wasOn) {
                publish(List.of(), status);
            }
            return status;
        }
    }

    public Map<String, Object> status() {
        synchronized (state) {
            return statusOf();
        }
    }

    /**
     * Retained records after {@code afterSeq}, oldest first, at most {@code
     * limit} and within 448 KiB of JSON.
     */
    public Map<String, Object> snapshot(Long afterSeq, Integer limit) {
        int max = Math.min(limit == null ? SNAPSHOT_DEFAULT_LIMIT : limit, SNAPSHOT_MAX_LIMIT);
        long after = afterSeq == null ? 0 : afterSeq;
        synchronized (state) {
            var records = new ArrayList<Object>();
            long bytes = 2;
            if (session != null) {
                for (var kept : session.records) {
                    if (kept.seq() <= after) {
                        continue;
                    }
                    if (records.size() >= max) {
                        break;
                    }
                    long size = kept.size() + 1L;
                    if (!records.isEmpty() && bytes + size > SNAPSHOT_MAX_BYTES) {
                        break;
                    }
                    bytes += size;
                    records.add(kept.record());
                }
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("capture", statusOf());
            out.put("records", records);
            return out;
        }
    }

    private Map<String, Object> statusOf() {
        var m = new LinkedHashMap<String, Object>();
        m.put("active", session != null);
        if (session != null) {
            m.put("startedAt", session.startedAt);
        }
        m.put("payloads", payloads);
        m.put("maxRecords", (long) MAX_RECORDS);
        m.put("maxPayloadBytes", (long) MAX_PAYLOAD_BYTES);
        m.put("retained",
                session == null ? 0L : (long) session.records.size());
        m.put("evicted", session == null ? 0L : session.evicted);
        m.put("dropped", session == null ? 0L : session.dropped);
        m.put("oversized", session == null ? 0L : session.oversized);
        m.put("nextSeq", session == null ? 1L : session.nextSeq);
        return m;
    }

    private void publish(List<Object> records, Map<String, Object> capture) {
        var s = sink;
        if (s != null) {
            var data = new LinkedHashMap<String, Object>();
            data.put("records", records);
            data.put("capture", capture);
            s.accept(data);
        }
    }

    /**
     * Records one frame of a link to {@code peer}; never blocks. {@code bytes}
     * is its encoded size.
     */
    public void observe(Peer peer, String direction, Map<String, Object> frame,
                        int bytes) {
        if (!active) {
            return;
        }
        boolean withPayloads = payloads;
        boolean light = !withPayloads || bytes > MAX_PAYLOAD_BYTES;
        int cost = light ? LIGHT_BYTES : bytes;
        Session s;
        synchronized (state) {
            s = session;
            if (s == null) {
                return;
            }
            if (s.queued.get() + cost > QUEUE_BYTES) {
                s.dropped++;
                return;
            }
            s.queued.addAndGet(cost);
        }
        Map<String, Object> body;
        try {
            body = light ? lightFrame(frame) : maskedCopy(frame);
        } catch (RuntimeException e) {
            body = Map.of("type", String.valueOf(frame.get("type")));
        }
        var captured = new Captured(Instant.now(), peer, direction, body, light,
                withPayloads && bytes > MAX_PAYLOAD_BYTES, bytes, cost);
        if (!s.queue.offer(captured)) {
            s.queued.addAndGet(-cost);
            synchronized (state) {
                if (session == s) {
                    s.dropped++;
                }
            }
        }
    }

    private void collect(Session s) {
        while (true) {
            Captured first;
            try {
                first = s.queue.poll(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                return;
            }
            synchronized (state) {
                if (session != s) {
                    return;
                }
            }
            if (first == null) {
                continue;
            }
            var batch = new ArrayList<Captured>();
            batch.add(first);
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(BATCH_WINDOW_MS);
            while (batch.size() < BATCH_MAX) {
                long left = deadline - System.nanoTime();
                Captured next;
                try {
                    next = left <= 0 ? s.queue.poll() : s.queue.poll(left, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    return;
                }
                if (next == null) {
                    break;
                }
                batch.add(next);
            }
            s.queued.addAndGet(-batch.stream()
                    .mapToLong(Captured::cost)
                    .sum());
            ingest(s, batch);
        }
    }

    private void ingest(Session s, List<Captured> batch) {
        boolean withPayloads = payloads;
        var drafts = batch.stream()
                          .map(c -> render(c, withPayloads))
                          .toList();
        synchronized (publishing) {
            var records = new ArrayList<Object>();
            Map<String, Object> capture;
            synchronized (state) {
                if (session != s) {
                    return;
                }
                for (var d : drafts) {
                    long seq = s.nextSeq++;
                    if (Boolean.TRUE.equals(d.get("truncated"))) {
                        s.oversized++;
                    }
                    var record = new LinkedHashMap<String, Object>(d);
                    record.remove("__size");
                    record.put("seq", seq);
                    s.records.addLast(new Kept(seq, record,
                            ((Number) d.get("__size")).intValue()));
                    while (s.records.size() > MAX_RECORDS) {
                        s.records.removeFirst();
                        s.evicted++;
                    }
                    records.add(record);
                }
                capture = statusOf();
            }
            publish(records, capture);
        }
    }

    private static Map<String, Object> render(Captured c, boolean withPayloads) {
        Object payload = Json.parse(Json.write(c.body()));
        payload = redact(payload);
        @SuppressWarnings("unchecked")
        Map<String, Object> p = payload instanceof Map<?, ?> m ? (Map<String, Object>) m : new LinkedHashMap<>();
        String frameType = p.get("type") instanceof String t ? t : "unknown";
        var record = new LinkedHashMap<String, Object>();
        record.put("at", iso(c.at().truncatedTo(ChronoUnit.MILLIS)));
        record.put("direction", c.direction());
        record.put("peer", c.peer().json());
        record.put("frameType", frameType);
        if (p.get("agentId") instanceof String a) {
            record.put("agentId", a);
        }
        if (p.get("requestId") instanceof String r) {
            record.put("requestId", r);
        }
        record.put("bytes", (long) c.bytes());
        record.put("summary", clip(summarize(frameType, p), SUMMARY_BYTES));
        if (c.light()) {
            if (c.truncated()) {
                record.put("truncated", true);
            }
        } else if (withPayloads) {
            int size = Json.write(p).getBytes(StandardCharsets.UTF_8).length;
            if (size > MAX_PAYLOAD_BYTES) {
                record.put("truncated", true);
            } else {
                record.put("payload", p);
            }
        }
        int size = Json.write(record).getBytes(StandardCharsets.UTF_8).length + SEQ_BYTES;
        record.put("__size", (long) size);
        return record;
    }

    private static final DateTimeFormatter ISO_MS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    /**
     * RFC 3339 UTC with a fixed three-digit fraction (the port's fixed-width
     * timestamps, bug #2).
     */
    static String iso(Instant at) {
        return ISO_MS.format(at);
    }

    // ---- frames ---------------------------------------------------------------------------------

    /**
     * The frame as kept: an agent secret's value and a forge token never enter
     * the queue.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> maskedCopy(Map<String, Object> frame) {
        var copy = (Map<String, Object>) Json.parse(Json.write(frame));
        String type = String.valueOf(copy.get("type"));
        if (type.equals("secretPut") && copy.containsKey("value")) {
            copy.put("value", MASK);
        }
        if (type.equals("forgeToken") && copy.get("token") != null) {
            copy.put("token", MASK);
        }
        if (type.equals("nodeInviteReply") && copy.get("uri") != null) {
            copy.put("uri", MASK);
        }
        return copy;
    }

    private static Object field(Object text) {
        return text instanceof String s ? clip(s, FIELD_BYTES) : text;
    }

    /**
     * The type, the ids and the fields {@link #summarize} reads; never a
     * prompt, params, result or journal body.
     */
    private static Map<String, Object> lightFrame(Map<String, Object> f) {
        String type = String.valueOf(f.get("type"));
        var m = new LinkedHashMap<String, Object>();
        m.put("type", type);
        switch (type) {
            case "hello" -> {
                var binding = new LinkedHashMap<String, Object>();
                binding.put("generation", f.get("binding") instanceof Map<?, ?> b ? b.get("generation") : null);
                m.put("binding", binding);
                m.put("leaseAgentCount", (long) (f.get("leaseAgents") instanceof List<?> l ? l.size() : 0));
            }
            case "welcome" -> {
                m.put("protocol", f.get("protocol"));
                m.put("runningAgentCount", (long) (f.get("runningAgents") instanceof List<?> l ? l.size() : 0));
            }
            case "heartbeat", "heartbeatReply" -> m.put("nonce", f.get("nonce"));
            case "launch" -> {
                m.put("agentId", field(f.get("agentId")));
                m.put("provider", field(f.get("provider")));
                m.put("model", field(f.get("model")));
            }
            case "prompt" -> {
                m.put("agentId", field(f.get("agentId")));
                m.put("turnId", field(f.get("turnId")));
            }
            case "cancel" -> m.put("agentId", field(f.get("agentId")));
            case "stop", "stopAck" -> {
                m.put("agentId", field(f.get("agentId")));
                m.put("stopId", f.get("stopId"));
                if (Boolean.TRUE.equals(f.get("final"))) {
                    m.put("final", true);
                }
                if (f.get("finalPush") != null) {
                    m.put("finalPush", f.get("finalPush"));
                }
            }
            case "journal" -> {
                m.put("seq", f.get("seq"));
                var body = new LinkedHashMap<String, Object>();
                body.put("kind", f.get("body") instanceof Map<?, ?> b ? b.get("kind") : null);
                m.put("body", body);
                if (f.get("agentId") != null) {
                    m.put("agentId", field(f.get("agentId")));
                }
            }
            case "ack" -> m.put("seq", f.get("seq"));
            case "replayComplete" -> m.put("throughSeq", f.get("throughSeq"));
            case "request" -> {
                m.put("requestId", f.get("requestId"));
                m.put("agentId", field(f.get("agentId")));
                m.put("method", field(f.get("method")));
                if (f.get("params") instanceof Map<?, ?> params && params.get("method") instanceof String method) {
                    m.put("params", Map.of("method", field(method)));
                }
            }
            case "response" -> {
                m.put("requestId", f.get("requestId"));
                var outcome = new LinkedHashMap<String, Object>();
                if (f.get("outcome") instanceof Map<?, ?> o && o.get("err") instanceof Map<?, ?> err) {
                    outcome.put("err", Map.of("code", err.get("code")));
                } else {
                    outcome.put("ok", null);
                }
                m.put("outcome", outcome);
            }
            case "cancelRequest" -> m.put("requestId", f.get("requestId"));
            case "nodeInvite" -> m.put("requestId", f.get("requestId"));
            case "nodeInviteReply" -> {
                m.put("requestId", f.get("requestId"));
                m.put("outcome", f.get("outcome"));
                if (f.get("error") != null) {
                    m.put("error", field(f.get("error")));
                }
            }
            case "workerStop" -> {
                m.put("requestId", f.get("requestId"));
                m.put("agentId", field(f.get("agentId")));
                m.put("asyncTaskId", field(f.get("asyncTaskId")));
            }
            case "workerStopReply" -> {
                m.put("requestId", f.get("requestId"));
                m.put("stopped", f.get("stopped"));
                if (f.get("error") != null) {
                    m.put("error", field(f.get("error")));
                }
            }
            case "steer" -> {
                m.put("requestId", f.get("requestId"));
                m.put("agentId", field(f.get("agentId")));
            }
            case "steerReply" -> {
                m.put("requestId", f.get("requestId"));
                m.put("injected", f.get("injected"));
                if (f.get("error") != null) {
                    m.put("error", field(f.get("error")));
                }
            }
            default -> {
                if (f.get("agentId") != null) {
                    m.put("agentId", field(f.get("agentId")));
                }
            }
        }
        return m;
    }

    static String clip(String text, int max) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= max) {
            return text;
        }
        int end = max - 3;
        while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(bytes, 0, end, StandardCharsets.UTF_8) + "…";
    }

    private static String text(Map<String, Object> f, String key) {
        return f.get(key) instanceof String s ? s : "?";
    }

    private static String number(Object value, String key) {
        if (!(value instanceof Map<?, ?> m) || !m.containsKey(key)) {
            return "?";
        }
        Object v = m.get(key);
        return v instanceof String s ? s : Json.write(v);
    }

    /** A short line naming the frame, from fields that are never secret. */
    static String summarize(String type, Map<String, Object> f) {
        String agent = text(f, "agentId");
        return switch (type) {
            case "hello" -> "hello generation " + (f.get("binding") == null ? "?" : number(f.get("binding"), "generation"));
            case "welcome" ->
                    "welcome protocol "
                            + number(f, "protocol")
                            + ", "
                            + (f.get("runningAgents") instanceof List<?> l
                                    ? l.size()
                                    : f.get("runningAgentCount") instanceof Number n ? n.longValue() : 0)
                            + " running agents";
            case "heartbeat", "heartbeatReply" -> type + " " + number(f, "nonce");
            case "launch" -> "launch "
                    + agent
                    + " with "
                    + text(f, "provider")
                    + (f.get("model") instanceof String model ? " (" + model + ")" : "");
            case "prompt" -> "prompt " + agent + " turn " + text(f, "turnId");
            case "cancel", "stop" -> type + " " + agent;
            case "stopAck" -> "stopAck " + agent;
            case "journal" ->
                    "journal #"
                            + number(f, "seq")
                            + " "
                            + (f.get("homeId") instanceof String home ? "home " + home : agent)
                            + " "
                            + (f.get("body") instanceof Map<?, ?> b && b.get("kind") instanceof String k
                                    ? k
                                    : "?");
            case "ack" -> "ack #" + number(f, "seq");
            case "replayComplete" -> "replayComplete through #" + number(f, "throughSeq");
            case "request" -> {
                Object method = f.get("method");
                if (method == null || RemoteRouting.CALL_METHOD.equals(method)) {
                    method = f.get("params") instanceof Map<?, ?> p ? p.get("method") : null;
                }
                yield "request "
                        + (method instanceof String s ? s : "?")
                        + " for "
                        + agent;
            }
            case "response" ->
                    f.get("outcome") instanceof Map<?, ?> o && o.get("err") != null
                            ? "response error "
                                    + (o.get("err") instanceof Map<?, ?> err && err.get("code") != null
                                            ? Json.write(err.get("code"))
                                            : "?")
                            : "response ok";
            default -> type;
        };
    }

    // ---- redaction ------------------------------------------------------------------------------

    private static final List<String> VISIBLE_KEYS = List.of("fingerprint", "credentialId", "stopId", "requestId");
    private static final List<String> SECRET_WORDS = List.of("token", "secret", "password", "credential", "authorization", "cookie",
            "cert");

    /**
     * Whether {@code key} matches {@code
     * token|secret|password|credential|authorization|cookie|private.?key|cert},
     * case-insensitive.
     */
    static boolean secretKey(String key) {
        if (VISIBLE_KEYS.contains(key)) {
            return false;
        }
        String k = key.toLowerCase(Locale.ROOT);
        for (String word : SECRET_WORDS) {
            if (k.contains(word)) {
                return true;
            }
        }
        int at = k.indexOf("private");
        while (at >= 0) {
            String rest = k.substring(at + "private".length());
            if (rest.startsWith("key")
                    || rest.length() > 1 && rest.offsetByCodePoints(0, 1) <= rest.length() && rest.substring(rest.offsetByCodePoints(0, 1)).startsWith("key")) {
                return true;
            }
            at = k.indexOf("private", at + 1);
        }
        return false;
    }

    /** {@code value} with every secret masked as {@code "***"}. */
    @SuppressWarnings("unchecked")
    static Object redact(Object value) {
        if (value instanceof Map<?, ?> map) {
            var out = new LinkedHashMap<String, Object>();
            for (var e : ((Map<String, Object>) map).entrySet()) {
                String key = e.getKey();
                Object child = e.getValue();
                if (key.equals("profileEnv")) {
                    out.put(key, redactProfileEnv(child));
                } else if (key.equals("env")) {
                    out.put(key, redactEnv(child));
                } else if (secretKey(key) && !(child == null || child instanceof Number || child instanceof Boolean)) {
                    out.put(key, MASK);
                } else {
                    out.put(key, redact(child));
                }
            }
            return out;
        }
        if (value instanceof List<?> list) {
            var out = new ArrayList<Object>();
            for (Object item : list) {
                out.add(redact(item));
            }
            return out;
        }
        if (value instanceof String s && s.stripLeading().startsWith("-----BEGIN")) {
            return MASK;
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    private static Object redactProfileEnv(Object overlay) {
        if (overlay instanceof Map<?, ?> map) {
            var out = new LinkedHashMap<String, Object>();
            for (var e : ((Map<String, Object>) map).entrySet()) {
                out.put(e.getKey(),
                        e.getKey().equals("env") ? redactEnv(e.getValue()) : redact(e.getValue()));
            }
            return out;
        }
        return redactEnv(overlay);
    }

    @SuppressWarnings("unchecked")
    private static Object redactEnv(Object env) {
        if (env instanceof List<?> entries) {
            var out = new ArrayList<Object>();
            for (Object entry : entries) {
                Object item = entry;
                if (item instanceof Map<?, ?> m && m.containsKey("value") && m.get("value") != null) {
                    var copy = new LinkedHashMap<String, Object>((Map<String, Object>) m);
                    copy.put("value", MASK);
                    item = copy;
                }
                out.add(redact(item));
            }
            return out;
        }
        if (env instanceof Map<?, ?> map) {
            var out = new LinkedHashMap<String, Object>();
            for (var e : ((Map<String, Object>) map).entrySet()) {
                out.put(e.getKey(), e.getValue() == null ? null : MASK);
            }
            return out;
        }
        if (env instanceof String) {
            return MASK;
        }
        return env;
    }

    // ---- methods --------------------------------------------------------------------------------

    /**
     * {@code remoteLinkTraffic.start / stop / snapshot}, owner-only; batches go
     * out as the transient {@code remoteLinkTraffic:records} event.
     */
    public void register(Router router, EventBus events) {
        useSink(data -> events.publishTransient("remoteLinkTraffic:records", "", data));
        router.register("remoteLinkTraffic.start",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteLinkTraffic.start");
                    return Map.of("capture", start(payloadsParam(p.raw())));
                });
        router.register("remoteLinkTraffic.stop",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteLinkTraffic.stop");
                    return Map.of("capture", stop());
                });
        router.register(
                "remoteLinkTraffic.snapshot",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteLinkTraffic.snapshot");
                    Long after = count(p.raw(), "afterSeq", Long.MAX_VALUE);
                    Long limit = count(p.raw(), "limit", SNAPSHOT_MAX_LIMIT);
                    if (limit != null && limit == 0) {
                        throw RpcException.invalidParams("limit must be between 1 and " + SNAPSHOT_MAX_LIMIT);
                    }
                    return snapshot(after, limit == null ? null : limit.intValue());
                });
    }

    /** {@code remoteLinkTraffic.start} params. */
    static boolean payloadsParam(Map<String, Object> p) {
        Object v = p.get("payloads");
        if (v == null) {
            return true;
        }
        if (v instanceof Boolean b) {
            return b;
        }
        throw RpcException.invalidParams("payloads must be a boolean");
    }

    /** An optional non-negative integer param of at most {@code max}. */
    static Long count(Map<String, Object> p, String name, long max) {
        Object v = p.get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof Long l && l >= 0 && l <= max) {
            return l;
        }
        throw RpcException.invalidParams(name + " must be a non-negative integer of at most " + max);
    }
}
