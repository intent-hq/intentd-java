package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.ScriptDef;

/**
 * Saved-script definitions ({@code script.create / list / get / archive /
 * restore / remove}, PROTOCOL §5.11), ported from intentd's {@code
 * script_ops.rs}: the store is the durable copy and an in-memory registry
 * holds each live definition with its runtime state; a workspace's
 * repo-config scripts are imported once, the first time it lists scripts.
 * Running scripts (start / stop / output / run) come in the next step.
 */
public final class ScriptService {
    static final int TEXT_FIELD_MAX_BYTES = 4 * 1024;
    static final int ENV_MAX_BYTES = 64 * 1024;
    static final int FULL_PAGE_MAX_BYTES = 480_000;
    static final int LIST_ENVELOPE_RESERVE = 1024;
    static final int SINGLE_READ_BUDGET_BYTES = 480_000;
    static final int MIN_PART_JSON_BYTES = 64 * 1024;

    /** A live definition and its runtime state ({@code ManagedScript}). */
    static final class Managed {
        volatile ScriptDef def;
        final Map<String, Object> state;

        Managed(ScriptDef def) {
            this.def = def;
            this.state = new LinkedHashMap<>();
            state.put("status", "idle");
            state.put("restartCount", 0L);
        }
    }

    private final Store store;
    private final EventBus events;
    private final FileService files;

    /** (workspaceId, scriptId) → live definition. */
    final Map<List<String>, Managed> scripts = new ConcurrentHashMap<>();

    private final Map<String, Object> workspaceLocks = new ConcurrentHashMap<>();

    public ScriptService(Store store, EventBus events, FileService files) {
        this.store = store;
        this.events = events;
        this.files = files;
        hydrate();
    }

    public void register(Router router) {
        router.register("script.create", (p, c) -> create(p));
        router.register("script.list", (p, c) -> list(p));
        router.register("script.get", (p, c) -> get(p));
        router.register("script.archive", (p, c) -> archive(p, true));
        router.register("script.restore", (p, c) -> archive(p, false));
        router.register("script.remove", (p, c) -> remove(p));
    }

    /** {@code hydrate}: every unarchived definition into the registry at boot. */
    private void hydrate() {
        for (ScriptDef d : store.tx(db -> {
            var out = new ArrayList<ScriptDef>();
            for (var w : store.listWorkspaces(db, true)) {
                out.addAll(store.listScripts(db, w.id(), false));
            }
            return out;
        })) {
            scripts.put(List.of(d.workspaceId(), d.id()),
                    new Managed(d));
        }
    }

    private static List<String> key(String ws, String id) {
        return List.of(ws, id);
    }

    private static RpcException notFound(String id) {
        return RpcException.notFound("not found: script " + id);
    }

    private static RpcException invalid(String message) {
        return RpcException.invalidParams("invalid params: " + message);
    }

    // ---- rows and events ---------------------------------------------------------------------

    /** {@code with_runtime}: the definition plus its runtime state. */
    static Map<String, Object> row(Managed m) {
        var row = m.def.toWire();
        row.put("runtime", new LinkedHashMap<>(m.state));
        return row;
    }

    private void emitChanged(String ws, String id, String action) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("scriptId", id);
        data.put("action", action);
        data.put("script", row(m));
        events.publish("script:changed", ws, data);
    }

    // ---- create ------------------------------------------------------------------------------

    private static int utf8(String s) {
        return s == null ? 0 : s.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * {@code check_script_fields}: 4 KiB name / cwd / category, 64 KiB of env
     * keys and values.
     */
    static void checkFields(String name, String cwd, String category,
                            Map<String, String> env) {
        for (String[] f : new String[][] {{"name", name}, {"cwd", cwd}, {"category", category}}) {
            int bytes = utf8(f[1]);
            if (bytes > TEXT_FIELD_MAX_BYTES) {
                throw invalid("script.create: `"
                        + f[0]
                        + "` is "
                        + bytes
                        + " bytes; the limit is "
                        + TEXT_FIELD_MAX_BYTES
                        + " bytes (UTF-8)");
            }
        }
        long envBytes = 0;
        if (env != null) {
            for (var e : env.entrySet()) {
                envBytes += utf8(e.getKey()) + utf8(e.getValue());
            }
        }
        if (envBytes > ENV_MAX_BYTES) {
            throw invalid("script.create: `env` keys and values total " + envBytes + " bytes; the limit is " + ENV_MAX_BYTES + " bytes (UTF-8)");
        }
    }

    /** {@code is_safe_relative}: not absolute, no {@code ..} component. */
    static boolean safeRelative(String rel) {
        Path p = Path.of(rel);
        if (p.isAbsolute()) {
            return false;
        }
        for (Path part : p) {
            if (part.toString().equals("..")) {
                return false;
            }
        }
        return true;
    }

    private static Map<String, String> optStringMap(Params p, String name) {
        if (!(p.raw().get(name) instanceof Map<?, ?> m)) {
            return null;
        }
        var out = new TreeMap<String, String>(GitService::byteCompare);
        for (var e : m.entrySet()) {
            if (e.getValue() instanceof String v) {
                out.put((String) e.getKey(), v);
            }
        }
        return new LinkedHashMap<>(out);
    }

    private Map<String, Object> create(Params p) {
        String ws = GitService.requireWorkspace(p);
        Map<String, Object> raw = p.raw();
        if (raw.containsKey("remoteAuthor")) {
            throw RpcException.invalidParams("remote-script-author-readonly: remoteAuthor is set by the backend");
        }
        String name = GitService.requireStr(p, "name");
        String command = GitService.requireStr(p, "command");
        String mode = GitService.requireStr(p, "mode");
        if (!mode.equals("service") && !mode.equals("command")) {
            throw RpcException.invalidParams("Invalid mode: " + mode + " (expected \"service\" or \"command\")");
        }
        String purposeParam = null;
        if (raw.containsKey("purpose")) {
            Object v = raw.get("purpose");
            if (!(v instanceof String s) || !(s.equals("saved") || s.equals("oneOff"))) {
                String got = v instanceof String s ? "unknown variant `" + s + "`, expected `saved` or `oneOff`" : "invalid type: " + RepoConfigFile.unexpected(v) + ", expected a string";
                throw RpcException.invalidParams("Invalid purpose: " + got);
            }
            purposeParam = (String) v;
        }
        String cwd = raw.get("cwd") instanceof String s ? s : null;
        Map<String, String> env = optStringMap(p, "env");
        String category = raw.get("category") instanceof String s ? s : null;
        Boolean autoStart = raw.get("autoStart") instanceof Boolean b ? b : null;
        String scriptId = raw.get("scriptId") instanceof String s && !s.isEmpty()
                ? s
                : UUID.randomUUID().toString();
        checkFields(name, cwd, category, env);
        files.refuseIfRetired(ws);
        synchronized (workspaceLocks.computeIfAbsent(ws, k -> new Object())) {
            if (cwd != null && !safeRelative(cwd)) {
                throw invalid("cwd must be workspace-relative; absolute paths and '..' components are unsupported. Use '.' or omit cwd for the workspace root.");
            }
            Managed old = scripts.get(key(ws, scriptId));
            String source = old != null ? old.def.source() : "user";
            String createdAt = old != null ? old.def.createdAt() : Ids.now();
            String updatedAt = old != null ? Ids.now() : null;
            Map<String, Object> author = old != null ? old.def.remoteAuthor() : null;
            String previousPurpose = old != null ? old.def.purpose() : store.tx(db -> store.findScript(db, ws, scriptId, false))
                    .map(ScriptDef::purpose)
                    .orElse(null);
            String purpose = purposeParam != null
                    ? purposeParam
                    : previousPurpose != null
                            ? previousPurpose
                            : mode.equals("command") ? "oneOff" : "saved";
            boolean retireSaved = "saved".equals(previousPurpose) && purpose.equals("oneOff");
            if (purpose.equals("oneOff") && (!mode.equals("command") || Boolean.TRUE.equals(autoStart))) {
                throw invalid("oneOff requires command mode and autoStart disabled");
            }
            var def = new ScriptDef(
                    purpose,
                    null,
                    null,
                    scriptId,
                    ws,
                    name,
                    command,
                    cwd,
                    env,
                    mode,
                    category,
                    source,
                    autoStart,
                    createdAt,
                    updatedAt,
                    author);
            boolean stored = store.tx(db -> store.upsertScript(db, def, true));
            if (!stored) {
                throw notFound(scriptId);
            }
            String change = old != null ? "updated" : "created";
            scripts.put(key(ws, scriptId), new Managed(def));
            if (retireSaved) {
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", ws);
                data.put("scriptId", scriptId);
                data.put("action", "guest-access-revoked");
                events.publish("script:changed", ws, data);
            }
            emitChanged(ws, scriptId, change);
            return def.toWire();
        }
    }

    // ---- list --------------------------------------------------------------------------------

    /**
     * The one-time import of the repository's {@code .intent/config.json}
     * scripts when a workspace first lists scripts and has never held any.
     */
    private void bootstrap(String ws) {
        synchronized (workspaceLocks.computeIfAbsent(ws, k -> new Object())) {
            if (scripts.keySet()
                       .stream()
                       .anyMatch(k -> k.getFirst().equals(ws))
                    || store.tx(db -> store.scriptsInitialized(db, ws))) {
                return;
            }
            var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
            String repo = w == null ? null : w.str("repository_path");
            if (repo == null || repo.isEmpty()) {
                return;
            }
            Object repoScripts = RepoConfigFile.read(Path.of(repo)).get("scripts");
            if (!(repoScripts instanceof List<?> list) || list.isEmpty()) {
                return;
            }
            String now = Ids.now();
            var defs = new ArrayList<ScriptDef>();
            for (Object o : list) {
                @SuppressWarnings("unchecked")
                var s = (Map<String, Object>) o;
                @SuppressWarnings("unchecked")
                var env = (Map<String, String>) s.get("env");
                try {
                    checkFields((String) s.get("name"), (String) s.get("cwd"),
                            null, env);
                } catch (RpcException e) {
                    continue;
                }
                defs.add(
                        new ScriptDef(
                                "saved",
                                null,
                                null,
                                UUID.randomUUID().toString(),
                                ws,
                                (String) s.get("name"),
                                (String) s.get("command"),
                                (String) s.get("cwd"),
                                env,
                                (String) s.get("mode"),
                                (String) s.get("category"),
                                "user",
                                (Boolean) s.get("autoStart"),
                                now,
                                null,
                                null));
            }
            if (store.tx(db -> store.bootstrapScripts(db, ws, defs))) {
                for (ScriptDef d : defs) {
                    scripts.put(key(ws, d.id()), new Managed(d));
                }
                for (ScriptDef d : defs) {
                    emitChanged(ws, d.id(), "created");
                }
            }
        }
    }

    private List<Managed> active(String ws) {
        return scripts.entrySet()
                      .stream()
                      .filter(e -> e.getKey()
                                    .getFirst()
                                    .equals(ws)
                              && e.getValue().def.archivedAt() == null)
                      .map(Entry::getValue)
                      .sorted((a, b) -> {
                          int c = a.def.createdAt().compareTo(b.def.createdAt());
                          return c != 0 ? c : a.def.id().compareTo(b.def.id());
                      })
                      .toList();
    }

    /** {@code ScriptListOptions::parse}. */
    record ListOptions(boolean summary, int limit, String cursor) {}

    static ListOptions parseOptions(Map<String, Object> value) {
        RpcException bad = invalid("only active lists are supported; summary limit is 1–200 and cursors must be nonempty");
        if (value.containsKey("archive") && !"active".equals(value.get("archive"))) {
            throw bad;
        }
        boolean summary;
        if (!value.containsKey("view")) {
            summary = false;
        } else if ("full".equals(value.get("view"))) {
            summary = false;
        } else if ("summary".equals(value.get("view"))) {
            summary = true;
        } else {
            throw bad;
        }
        int limit = 100;
        if (value.containsKey("limit")) {
            if (!(value.get("limit") instanceof Long l) || l < 1 || l > 200) {
                throw bad;
            }
            limit = (int) (long) l;
        }
        String cursor = null;
        if (value.containsKey("cursor")) {
            if (!(value.get("cursor") instanceof String s) || s.isEmpty()) {
                throw bad;
            }
            cursor = s;
        }
        return new ListOptions(summary, limit, cursor);
    }

    static String scope(String method, String ws) {
        var l = new ArrayList<Object>(List.of(method, ws, "summary", "active"));
        l.add(null);
        return Json.write(l);
    }

    static String fullScope(String ws) {
        var l = new ArrayList<Object>(List.of("script.list", ws, "full", "active"));
        l.add(null);
        return Json.write(l);
    }

    static String cursor(String scope, String createdAt, String id) {
        var m = new LinkedHashMap<String, Object>();
        m.put("version", 1L);
        m.put("scope", scope);
        m.put("created_at", createdAt);
        m.put("id", id);
        return Json.write(m);
    }

    /**
     * {@code ScriptListOptions::boundary}: (created_at, id) after which the
     * page starts.
     */
    static String[] boundary(ListOptions o, String scope) {
        if (o.cursor() == null) {
            return null;
        }
        RpcException bad = invalid("invalid or mismatched script list cursor");
        Object parsed;
        try {
            parsed = Json.parse(o.cursor());
        } catch (ParseException e) {
            throw bad;
        }
        if (!(parsed instanceof Map<?, ?> m)
                || m.size() != 4
                || !(m.get("version") instanceof Long v)
                || v != 1
                || !scope.equals(m.get("scope"))
                || !(m.get("created_at") instanceof String c)
                || c.isEmpty()
                || !(m.get("id") instanceof String id)
                || id.isEmpty()) {
            throw bad;
        }
        return new String[] {(String) m.get("created_at"), (String) m.get("id")};
    }

    private Map<String, Object> list(Params p) {
        String ws = GitService.requireWorkspace(p);
        Map<String, Object> raw = p.raw();
        ListOptions options;
        if (raw.containsKey("view") && !"full".equals(raw.get("view"))) {
            options = parseOptions(raw);
        } else {
            var summary = new LinkedHashMap<>(raw);
            summary.put("view", "summary");
            ListOptions o = parseOptions(summary);
            options = new ListOptions(false, o.limit(), o.cursor());
        }
        bootstrap(ws);
        return options.summary() ? summaryPage(ws, options) : fullPage(ws, options);
    }

    private static int compareKey(ScriptDef d, String[] b) {
        int c = d.createdAt().compareTo(b[0]);
        return c != 0 ? c : d.id().compareTo(b[1]);
    }

    private Map<String, Object> fullPage(String ws, ListOptions o) {
        String scope = fullScope(ws);
        String[] after = boundary(o, scope);
        var rows = active(ws)
                .stream()
                .filter(m -> after == null || compareKey(m.def, after) > 0)
                .toList();
        var page = new ArrayList<Object>();
        long bytes = 0;
        for (Managed m : rows) {
            var row = row(m);
            boundRow(row, FULL_PAGE_MAX_BYTES - LIST_ENVELOPE_RESERVE, List.of("id", "workspaceId", "createdAt"));
            long len = Json.write(row).getBytes(StandardCharsets.UTF_8).length + 1L;
            if (page.size() == o.limit() || (!page.isEmpty() && bytes + len > FULL_PAGE_MAX_BYTES)) {
                break;
            }
            bytes += len;
            page.add(row);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("scripts", page);
        if (page.size() < rows.size()) {
            ScriptDef last = rows.get(page.size() - 1).def;
            out.put("nextCursor",
                    cursor(scope, last.createdAt(), last.id()));
        }
        // serde: {"scripts": …} then nextCursor; the scripts key is set last in intentd but keeps its first position.
        return out;
    }

    /**
     * {@code bound_row}: drop the largest fields (not {@code keep}) until the
     * row fits.
     */
    static void boundRow(Map<String, Object> row, int budget, List<String> keep) {
        if (Json.write(row).getBytes(StandardCharsets.UTF_8).length <= budget) {
            return;
        }
        var fields = new ArrayList<Entry<Integer, String>>();
        for (var e : row.entrySet()) {
            if (!keep.contains(e.getKey())) {
                fields.add(Map.entry(Json.write(e.getValue()).getBytes(StandardCharsets.UTF_8).length,
                        e.getKey()));
            }
        }
        fields.sort((a, b) -> {
            int c = Integer.compare(b.getKey(), a.getKey());
            return c != 0 ? c : GitService.byteCompare(b.getValue(), a.getValue());
        });
        for (var f : fields) {
            Object value = row.get(f.getValue());
            CatalogPage.swapRemove(row, f.getValue());
            long size = value instanceof String s ? utf8(s) : Json.write(value).getBytes(StandardCharsets.UTF_8).length;
            row.put(f.getValue() + "Omitted", true);
            row.put(f.getValue() + "Bytes", size);
            if (Json.write(row).getBytes(StandardCharsets.UTF_8).length <= budget) {
                break;
            }
        }
    }

    /**
     * UTF-8 prefix of at most {@code limit} bytes, on a char boundary; and
     * whether it was cut.
     */
    static String bytePrefix(String text, int limit) {
        var b = text.getBytes(StandardCharsets.UTF_8);
        if (b.length <= limit) {
            return text;
        }
        int end = limit;
        while (end > 0 && (b[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(b, 0, end, StandardCharsets.UTF_8);
    }

    private static String codePointPrefix(String s, int count) {
        int n = s.codePointCount(0, s.length());
        return n <= count ? s : s.substring(0, s.offsetByCodePoints(0, count));
    }

    /**
     * The store's summary projection of one row, with serde_json's swap-remove
     * key order.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> summaryRow(ScriptDef d) {
        var row = new LinkedHashMap<String, Object>();
        row.put("id", d.id());
        row.put("workspaceId", d.workspaceId());
        row.put("name", d.name());
        row.put("mode", d.mode());
        row.put("source", d.source());
        row.put("createdAt", d.createdAt());
        row.put("updatedAt", d.updatedAt());
        row.put("category", d.category());
        row.put("autoStart",
                d.autoStart() == null ? null : (Object) (d.autoStart() ? 1L : 0L));
        row.put("purpose", d.purpose());
        row.put("commandPreview", codePointPrefix(d.command(), 160));
        row.put("commandBytes", (long) utf8(d.command()));
        Map<String, Object> lastRun = null;
        String lastError = null;
        if (d.lastRun() != null) {
            lastRun = new LinkedHashMap<>(d.lastRun());
            Object e = lastRun.remove("error");
            lastError = e instanceof String s ? s : null;
        }
        row.put("lastRun", lastRun);
        row.put("lastError", lastError == null ? null : codePointPrefix(lastError, 256));
        row.put("lastErrorBytes",
                lastError == null ? null : (Object) (long) utf8(lastError));
        row.put("remoteAuthor", d.remoteAuthor());
        row.values().removeIf(v -> v == null);
        String preview = bytePrefix((String) row.get("commandPreview"), 160);
        row.put("commandTruncated", (Long) row.get("commandBytes") > utf8(preview));
        row.put("commandPreview", preview);
        CatalogPage.swapRemove(row, "commandBytes");
        if (row.get("autoStart") instanceof Long n) {
            row.put("autoStart", n != 0);
        }
        if (row.get("lastError") instanceof String err) {
            String prefix = bytePrefix(err, 256);
            var lr = (Map<String, Object>) row.get("lastRun");
            if ((Long) row.get("lastErrorBytes") > utf8(prefix)) {
                lr.put("errorTruncated", true);
            }
            lr.put("error", prefix);
        }
        CatalogPage.swapRemove(row, "lastError");
        CatalogPage.swapRemove(row, "lastErrorBytes");
        return row;
    }

    private Map<String, Object> summaryPage(String ws, ListOptions o) {
        String scope = scope("script.list", ws);
        String[] before = boundary(o, scope);
        List<ScriptDef> defs = new ArrayList<>(store.tx(db -> store.listScripts(db, ws, false)));
        defs.sort((a, b) -> {
            int c = b.createdAt().compareTo(a.createdAt());
            return c != 0 ? c : b.id().compareTo(a.id());
        });
        var keys = defs.stream()
                       .filter(d -> before == null || compareKey(d, before) < 0)
                       .limit(o.limit() + 1L)
                       .toList();
        boolean more = keys.size() > o.limit();
        keys = keys.subList(0,
                Math.min(keys.size(), o.limit()));
        var rows = new ArrayList<Object>();
        for (ScriptDef d : keys) {
            var row = summaryRow(d);
            Managed m = scripts.get(key(ws, d.id()));
            var runtime = new LinkedHashMap<String, Object>(m == null ? new Managed(d).state : m.state);
            if (runtime.get("error") instanceof String err) {
                String prefix = bytePrefix(err, 256);
                runtime.put("error", prefix);
                if (!prefix.equals(err)) {
                    runtime.put("errorTruncated", true);
                }
            }
            row.put("runtime", runtime);
            rows.add(row);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("view", "summary");
        out.put("scripts", rows);
        if (more) {
            ScriptDef last = keys.getLast();
            out.put("nextCursor",
                    cursor(scope, last.createdAt(), last.id()));
        }
        return out;
    }

    // ---- get ---------------------------------------------------------------------------------

    private Map<String, Object> get(Params p) {
        String ws = GitService.requireWorkspace(p);
        int offset = 0;
        Object off = p.raw().get("commandOffset");
        if (off != null) {
            if (!(off instanceof Long l) || l < 1) {
                throw RpcException.invalidParams("commandOffset must be a positive integer");
            }
            offset = (int) Math.min(l, Integer.MAX_VALUE);
        }
        String id = GitService.requireStr(p, "scriptId");
        ScriptDef def = store.tx(db -> store.findScript(db, ws, id, true)).orElseThrow(() -> invalid("unknown script ID"));
        Managed m = scripts.get(key(ws, id));
        var row = def.toWire();
        row.put("runtime", new LinkedHashMap<>(m != null ? m.state : new Managed(def).state));
        pageTextField(row, "command", offset, SINGLE_READ_BUDGET_BYTES);
        return row;
    }

    private static int jsonLen(Object v) {
        return Json.write(v).getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * {@code page_text_field}: a long text field split into offset windows that
     * fit the budget.
     */
    static void pageTextField(Map<String, Object> row, String field, int offset,
            int budget) {
        String full = row.get(field) instanceof String s ? s : "";
        byte[] bytes = full.getBytes(StandardCharsets.UTF_8);
        if (offset > 0 && (offset >= bytes.length || (bytes[offset] & 0xC0) == 0x80)) {
            throw RpcException.invalidParams(field
                    + "Offset ("
                    + offset
                    + ") is not a character boundary inside the "
                    + field
                    + " ("
                    + bytes.length
                    + " bytes)");
        }
        if (offset == 0 && jsonLen(row) <= budget) {
            return;
        }
        String cap = Character.toUpperCase(field.charAt(0)) + field.substring(1);
        String[] markers = {field + "Truncated", field + "Bytes", field + "Offset",
                "next" + cap + "Offset"};
        row.put(field, "");
        row.put(markers[0], true);
        row.put(markers[1], (long) bytes.length);
        row.put(markers[2], (long) offset);
        row.put(markers[3], (long) bytes.length);
        int room = Math.max(budget - jsonLen(row), MIN_PART_JSON_BYTES);
        String rest = new String(bytes, offset, bytes.length - offset, StandardCharsets.UTF_8);
        int used = 0;
        int i = 0;
        while (i < rest.length()) {
            int cp = rest.codePointAt(i);
            int len = TerminalText.jsonEscapedLen(cp);
            if (used + len > room) {
                break;
            }
            used += len;
            i += Character.charCount(cp);
        }
        String part = rest.substring(0, i);
        if (part.isEmpty() && !rest.isEmpty()) {
            part = rest.substring(0, Character.charCount(rest.codePointAt(0)));
        }
        int end = offset + utf8(part);
        row.put(field, part);
        if (offset == 0 && end == bytes.length) {
            for (String k : markers) {
                row.remove(k);
            }
        } else {
            row.put(markers[3], end < bytes.length ? (Object) (long) end : null);
        }
    }

    // ---- archive / restore / remove ------------------------------------------------------------

    private Map<String, Object> archive(Params p, boolean archive) {
        if (!(p.raw().get("workspaceId") instanceof String ws) || ws.isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: workspaceId");
        }
        if (!p.raw().containsKey("scriptIds")) {
            throw RpcException.invalidParams("scriptIds is required");
        }
        if (!(p.raw().get("scriptIds") instanceof List<?> rawIds)) {
            throw RpcException.invalidParams("invalid type: " + RepoConfigFile.unexpected(p.raw().get("scriptIds")) + ", expected a sequence");
        }
        var ids = new ArrayList<String>();
        for (Object o : rawIds) {
            if (!(o instanceof String s)) {
                throw RpcException.invalidParams("invalid type: " + RepoConfigFile.unexpected(o) + ", expected a string");
            }
            ids.add(s);
        }
        if (ids.isEmpty() || ids.size() > 1000 || ids.stream().anyMatch(id -> SetContentRules.trimUnicode(id).isEmpty())) {
            throw RpcException.invalidParams("scriptIds must contain 1–1000 nonempty IDs");
        }
        var succeeded = new ArrayList<Object>();
        var skipped = new ArrayList<Object>();
        var seen = new HashSet<String>();
        for (String id : ids) {
            if (!seen.add(id)) {
                continue;
            }
            files.refuseIfRetired(ws);
            var durable = store.tx(db -> store.findScript(db, ws, id, false)).orElse(null);
            Managed m = durable == null ? null : scripts.computeIfAbsent(key(ws, id), k -> new Managed(durable));
            String reason = null;
            String timestamp = null;
            if (m == null) {
                reason = "notFound";
            } else if (archive && m.def.mode().equals("service")) {
                reason = "service";
            } else if (archive && isLive(m)) {
                reason = "live";
            } else {
                timestamp = archive
                        ? (m.def.archivedAt() != null ? m.def.archivedAt() : Ids.now())
                        : null;
            }
            if (reason != null) {
                var s = new LinkedHashMap<String, Object>();
                s.put("scriptId", id);
                s.put("reason", reason);
                skipped.add(s);
                continue;
            }
            if (!Objects.equals(m.def.archivedAt(), timestamp)) {
                String t = timestamp;
                store.tx(db -> store.setScriptArchivedAt(db, ws, id, t));
                ScriptDef d = m.def;
                m.def = new ScriptDef(
                        d.purpose(),
                        t,
                        d.lastRun(),
                        d.id(),
                        d.workspaceId(),
                        d.name(),
                        d.command(),
                        d.cwd(),
                        d.env(),
                        d.mode(),
                        d.category(),
                        d.source(),
                        d.autoStart(),
                        d.createdAt(),
                        d.updatedAt(),
                        d.remoteAuthor());
                emitChanged(ws, id, "updated");
            }
            succeeded.add(id);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put(archive ? "archived" : "restored", succeeded);
        out.put("skipped", skipped);
        return out;
    }

    /** A run is in progress (start / stop come with the next step). */
    static boolean isLive(Managed m) {
        Object status = m.state.get("status");
        return "starting".equals(status) || "running".equals(status) || "restarting".equals(status);
    }

    private Map<String, Object> remove(Params p) {
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        files.refuseIfRetired(ws);
        if (!store.tx(db -> store.scriptWorkspace(db, id))
                  .map(ws::equals)
                  .orElse(false)) {
            throw notFound(id);
        }
        Managed m = scripts.remove(key(ws, id));
        if (m == null) {
            ScriptDef d = store.tx(db -> store.findScript(db, ws, id, false)).orElseThrow(() -> notFound(id));
            m = new Managed(d);
        }
        store.tx(db -> store.removeScript(db, ws, id));
        var data = new LinkedHashMap<String, Object>();
        data.put("scriptId", id);
        data.put("action", "removed");
        data.put("purpose", m.def.purpose());
        events.publish("script:changed", ws, data);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("scriptId", id);
        return out;
    }
}
