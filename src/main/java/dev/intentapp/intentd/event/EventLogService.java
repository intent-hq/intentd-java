package dev.intentapp.intentd.event;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Ids;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.EventQuery;
import dev.intentapp.intentd.store.Store.EventRow;

/**
 * The durable event log reads (protocol §5.10): {@code event.query}, {@code
 * event.workspaceSummary}, {@code event.agentActivity}, ported from intentd's
 * {@code event_query} and {@code event_ops}. Unlike intentd, an agent's {@code
 * lastActive} is its newest event in the window (intentd reads the rows newest
 * first and keeps the last one, the oldest). Not ported: the response byte
 * budget that trims oversized rows (no ported event is large), and the
 * collaborator allowlist (no multiplayer).
 */
public final class EventLogService {
    static final long MAX_LEGACY_LIMIT = 500;
    static final long DEFAULT_PAGE_LIMIT = 50;
    static final long MAX_PAGE_LIMIT = 200;
    private static final List<String> ACTOR_TYPES = List.of("user", "agent", "system", "external", "tool");

    private final Store store;

    public EventLogService(Store store) {
        this.store = store;
    }

    private volatile Function<Connection, String> desktopEpoch = c -> null;

    /** The desktop connection epoch of a reader ({@code current_connection}). */
    public void useDesktopEpoch(Function<Connection, String> desktopEpoch) {
        this.desktopEpoch = desktopEpoch;
    }

    /**
     * Runs a read with the wire reader's desktop identity bound ({@code
     * query_events}' filter).
     */
    private Object asReader(Connection c, Supplier<Object> body) {
        String principal = Caller.principalId();
        if (c == null || principal == null) {
            return body.get();
        }
        String epoch = desktopEpoch.apply(c);
        return ScopedValue.where(Store.DESKTOP_READER, new String[] {principal, epoch}).call(body::get);
    }

    public void register(Router router) {
        router.register("event.query",
                (p, c) -> asReader(c, () -> query(p)));
        router.register("event.workspaceSummary",
                (p, c) -> asReader(c, () -> workspaceSummary(p)));
        router.register("event.agentActivity",
                (p, c) -> asReader(c, () -> agentActivity(p)));
    }

    private static String requireWorkspace(Params p) {
        if (p.raw().get("workspaceId") instanceof String ws && !ws.isEmpty()) {
            return ws;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    /** intentd's {@code opt_str} with intentd's "only when truthy" rule. */
    private static String nonEmpty(Params p, String name) {
        return p.raw().get(name) instanceof String s && !s.isEmpty()
                ? s
                : null;
    }

    /**
     * intentd's {@code opt_int}: an integer, a float truncated toward zero, or
     * absent.
     */
    private static Long optInt(Params p, String name) {
        Object v = p.raw().get(name);
        if (v instanceof Long l) {
            return l;
        }
        if (v instanceof Double d) {
            return (long) (double) d;
        }
        return null;
    }

    /** {@code iso_minutes_ago}, in the port's fixed-width timestamp form. */
    private static String minutesAgo(long minutes) {
        return Ids.iso(Instant.now().minus(Duration.ofMinutes(minutes)));
    }

    private List<EventRow> run(EventQuery q) {
        return store.tx(db -> store.queryEvents(db, q));
    }

    private Object query(Params p) {
        String workspaceId = requireWorkspace(p);
        String token = p.raw().get("nextToken") instanceof String t ? t : null;
        boolean paginate = Boolean.TRUE.equals(p.raw().get("paginate")) || token != null;
        Long limit = optInt(p, "limit");
        String type = nonEmpty(p, "eventType");
        List<String> types = null;
        String prefix = null;
        if (type != null && !type.equals("*")) {
            if (type.endsWith(":*")) {
                prefix = type.substring(0, type.length() - 1);
            } else {
                types = List.of(type);
            }
        }
        String actorType = nonEmpty(p, "actorType");
        if (actorType != null && !ACTOR_TYPES.contains(actorType)) {
            return empty(paginate);
        }
        Long minutes = optInt(p, "minutesAgo");
        String since = minutes == null || minutes == 0
                ? null
                : minutesAgo(minutes);
        if (!paginate) {
            long legacy = Math.clamp(limit == null || limit == 0
                    ? 50
                    : limit,
                    1, MAX_LEGACY_LIMIT);
            return run(new EventQuery(workspaceId, types, prefix, actorType, nonEmpty(p, "actorId"), since, nonEmpty(p, "path"), legacy, null))
                    .stream()
                    .map(EventRow::toWire)
                    .toList();
        }
        long pageLimit = limit == null ? DEFAULT_PAGE_LIMIT : Math.clamp(limit, 1, MAX_PAGE_LIMIT);
        long offset = parseOffset(token);
        var rows = new ArrayList<>(
                run(
                        new EventQuery(
                                workspaceId,
                                types,
                                prefix,
                                actorType,
                                nonEmpty(p, "actorId"),
                                since,
                                nonEmpty(p, "path"),
                                pageLimit + 1,
                                offset)));
        boolean more = rows.size() > pageLimit;
        if (more) {
            rows.subList((int) pageLimit, rows.size()).clear();
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("items",
                rows.stream()
                    .map(EventRow::toWire)
                    .toList());
        result.put("nextToken", more ? offsetToken(offset + pageLimit) : null);
        return result;
    }

    private static Object empty(boolean paginate) {
        if (!paginate) {
            return List.of();
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("items", List.of());
        m.put("nextToken", null);
        return m;
    }

    /** {@code offset_token}: unpadded base64 of {@code {"o":n}}. */
    static String offsetToken(long offset) {
        return Base64.getEncoder()
                .withoutPadding()
                .encodeToString(("{\"o\":" + offset + "}").getBytes(StandardCharsets.UTF_8));
    }

    /** {@code parse_offset}: a malformed token starts from 0. */
    static long parseOffset(String token) {
        if (token == null || token.indexOf('=') >= 0) {
            return 0;
        }
        try {
            if (Json.parse(new String(Base64.getDecoder().decode(token), StandardCharsets.UTF_8)) instanceof Map<?, ?> m && m.get("o") instanceof Long o && o >= 0) {
                return o;
            }
        } catch (IllegalArgumentException e) {
            // Not base64 or not JSON: the newest page.
        }
        return 0;
    }

    // ---- summaries (event_ops) ---------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private static Map<String, Object> actor(EventRow e) {
        return e.actor() instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    private static String dataStr(EventRow e, String key) {
        return e.data() instanceof Map<?, ?> m && m.get(key) instanceof String s
                ? s
                : "";
    }

    /** {@code file_activity_combined} / {@code file_activity_named}. */
    private static Map<String, Object> fileActivity(EventRow e, boolean combined) {
        var m = new LinkedHashMap<String, Object>();
        m.put("path", dataStr(e, "path"));
        m.put("relativePath", dataStr(e, "relativePath"));
        m.put("action", dataStr(e, "action"));
        m.put("timestamp", e.timestamp());
        Object name = actor(e).get("name");
        String actorText = combined
                ? actor(e).get("type")
                        + ":"
                        + (name instanceof String s ? s : "undefined")
                : name instanceof String s ? s : null;
        if (actorText != null) {
            m.put("actor", actorText);
        }
        if (e.data() instanceof Map<?, ?> d) {
            if (d.containsKey("additions")) {
                m.put("additions", d.get("additions"));
            }
            if (d.containsKey("deletions")) {
                m.put("deletions", d.get("deletions"));
            }
        }
        return m;
    }

    /**
     * {@code aggregate_agent_activity}: per actor id, in first-seen order;
     * {@code lastActive} is the newest timestamp.
     */
    static List<Map<String, Object>> agentActivity(List<EventRow> events) {
        var byId = new LinkedHashMap<String, Map<String, Object>>();
        var files = new HashMap<String, LinkedHashSet<String>>();
        for (EventRow e : events) {
            if (!(actor(e).get("id") instanceof String id)) {
                continue;
            }
            var entry = byId.computeIfAbsent(
                    id,
                    k -> {
                        var m = new LinkedHashMap<String, Object>();
                        m.put("agentId", k);
                        if (actor(e).get("name") instanceof String name) {
                            m.put("agentName", name);
                        }
                        m.put("eventCount", 0L);
                        m.put("toolCalls", 0L);
                        m.put("filesModified", null);
                        m.put("lastActive", e.timestamp());
                        return m;
                    });
            entry.put("eventCount", (long) entry.get("eventCount") + 1);
            if (e.timestamp().compareTo((String) entry.get("lastActive")) > 0) {
                entry.put("lastActive", e.timestamp());
            }
            var seen = files.computeIfAbsent(id, k -> new LinkedHashSet<>());
            if (e.type().equals("agent:tool:call")) {
                entry.put("toolCalls", (long) entry.get("toolCalls") + 1);
                if (e.data() instanceof Map<?, ?> d && d.get("filesModified") instanceof List<?> list) {
                    for (Object f : list) {
                        if (f instanceof String s) {
                            seen.add(s);
                        }
                    }
                }
            }
            if (e.type().equals("file:changed")) {
                seen.add(dataStr(e, "path"));
            }
        }
        var out = new ArrayList<Map<String, Object>>();
        byId.forEach((id, m) -> {
            m.put("filesModified", new ArrayList<>(files.get(id)));
            out.add(m);
        });
        return out;
    }

    private Object workspaceSummary(Params p) {
        String workspaceId = requireWorkspace(p);
        Long m = optInt(p, "minutesAgo");
        long minutes = m == null || m == 0
                ? 60
                : m;
        List<EventRow> all = run(new EventQuery(workspaceId, null, null, null, null,
                minutesAgo(minutes), null, null, null));
        var fileEvents = all.stream()
                            .filter(e -> e.type().equals("file:changed"))
                            .toList();
        var counts = new LinkedHashMap<String, Long>();
        for (EventRow e : fileEvents) {
            counts.merge(dataStr(e, "path"), 1L, Long::sum);
        }
        var top = new ArrayList<Map<String, Object>>();
        counts.forEach(
                (path, n) -> {
                    var row = new LinkedHashMap<String, Object>();
                    row.put("path", path);
                    row.put("changeCount", n);
                    top.add(row);
                });
        top.sort(Comparator.comparingLong((Map<String, Object> r) -> (long) r.get("changeCount"))
                .reversed());
        var result = new LinkedHashMap<String, Object>();
        result.put("recentFiles",
                fileEvents.stream()
                          .limit(5)
                          .map(e -> fileActivity(e, true))
                          .toList());
        result.put("activeAgents",
                agentActivity(all.stream()
                                 .filter(e -> "agent".equals(actor(e).get("type")))
                                 .toList()));
        result.put("eventRate", (double) all.size() / minutes);
        result.put("topChangedFiles", top.subList(0, Math.min(5, top.size())));
        return result;
    }

    private Object agentActivity(Params p) {
        String workspaceId = requireWorkspace(p);
        String agentId = p.raw().get("agentId") instanceof String s ? s : null;
        if (agentId != null) {
            return run(new EventQuery(workspaceId, List.of("file:changed"), null, "agent", agentId, null, null, 100L, null))
                    .stream()
                    .map(e -> fileActivity(e, false))
                    .toList();
        }
        Long m = optInt(p, "minutesAgo");
        long minutes = m == null || m == 0
                ? 30
                : m;
        return agentActivity(run(new EventQuery(workspaceId, null, null, "agent", null,
                minutesAgo(minutes), null, null, null)));
    }
}
