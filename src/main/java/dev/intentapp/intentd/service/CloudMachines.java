package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.UUID;
import java.util.logging.Logger;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Cloud machines, first slice (nodes.md "Cloud machines"; intentd {@code
 * intent-svc-remote/src/cloud}): the owner's named E2B entries. {@code
 * cloudMachines.configure} creates or updates one (name, key, size, idle
 * pause and paused-delete days, template project), testing the key with one
 * E2B read and the size against the release's template manifest before it
 * saves anything; {@code list} returns the entries (keys never), {@code
 * remove} drops one with its key. The key lives in the secret store under
 * {@code cloudMachines.<id>.apiKey}; the entry under {@code cloud_provider}.
 *
 * <p>Port differences: E2B only (Northflank, Agent37 and Vercel entries are
 * refused); no sandboxes yet, so {@code pause} and {@code kill} answer
 * not-found and no capability flag is advertised.
 */
final class CloudMachines {
    private static final Logger LOG = Logger.getLogger(CloudMachines.class.getName());

    static final String E2B = "e2b";
    static final String LEGACY_ENTRY = "e2b";
    static final String E2B_NAME = "E2B";
    static final String DEFAULT_TEMPLATE_PROJECT = "intent";
    static final List<String> E2B_SIZES = List.of("2x4", "4x8", "8x16", "16x32");
    static final List<String> ALL_SIZES = List.of("2x4", "4x8", "8x16", "16x32", "4x16", "4x32");
    static final String DEFAULT_SIZE = "4x8";
    static final int MAX_ENTRIES = 16;
    static final int MAX_ENTRY_NAME_BYTES = 64;
    static final int MAX_KEY_BYTES = 4096;
    static final int MAX_ID_BYTES = 128;
    static final int MAX_PROJECT_BYTES = 128;
    static final String DEFAULT_API_URL = "https://api.e2b.app";
    static final String DEFAULT_MANIFEST_BASE_URL = "https://github.com/intent-hq/intentd-releases/releases/download";

    private final Store store;
    private final EventBus events;
    private final SecretStore secrets;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(Redirect.NORMAL)
            .build();

    CloudMachines(Store store, EventBus events, SecretStore secrets) {
        this.store = store;
        this.events = events;
        this.secrets = secrets;
    }

    void register(Router router) {
        router.register("cloudMachines.configure", (p, c) -> configure(p, c));
        router.register("cloudMachines.list", (p, c) -> list(c));
        router.register("cloudMachines.remove", (p, c) -> remove(p, c));
        router.register("cloudMachines.pause", (p, c) -> unknownMachine(p, c, "pause"));
        router.register("cloudMachines.kill", (p, c) -> unknownMachine(p, c, "kill"));
    }

    // ---- sizes ---------------------------------------------------------------------------------------

    static int vcpu(String size) {
        return Integer.parseInt(size.substring(0, size.indexOf('x')));
    }

    static long memoryMib(String size) {
        return Long.parseLong(size.substring(size.indexOf('x') + 1)) * 1024;
    }

    /** {@code CloudMachineSizeInfo} of an E2B entry. */
    static Map<String, Object> sizeInfo(String size) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", size);
        m.put("vcpu", (long) vcpu(size));
        m.put("memoryMiB", memoryMib(size));
        m.put("plan", vcpu(size) <= 4 ? "hobby" : "pro-raised-limits");
        return m;
    }

    // ---- errors --------------------------------------------------------------------------------------

    /**
     * {@code cloud_machine_unavailable}: -32602 for the owner's own fixes, else
     * -32603.
     */
    static RpcException unavailable(String reason, boolean retryable, Integer status,
            String message, String entry) {
        boolean internal = !List.of("not-configured", "key-rejected", "entry-required", "project-missing", "permission-denied").contains(reason);
        var extra = new LinkedHashMap<String, Object>();
        extra.put("provider", E2B);
        extra.put("reason", reason);
        extra.put("retryable", retryable);
        if (status != null) {
            extra.put("status", (long) status);
        }
        if (entry != null && !entry.isEmpty()) {
            extra.put("cloudMachineId", entry);
        }
        return RemoteMachines.coded(internal, "cloud-machine-unavailable", message, extra);
    }

    static RpcException notConfigured(String entry) {
        return unavailable("not-configured", false, null, "This E2B entry is not set up on this backend: add one with an E2B API key in Settings → Nodes.", entry);
    }

    static RpcException keyRejected(Integer status, String entry) {
        return unavailable("key-rejected", false, status, "E2B rejected the saved API key: save a working key for this E2B entry in Settings → Nodes.", entry);
    }

    static RpcException templateMissing(String template, String entry) {
        return unavailable("template-missing", false, null, "E2B has no template " + template + " for this backend's Intent version; no sandbox was left behind. Pick another size, or update Intent.",
                entry);
    }

    static RpcException entryNotFound(String id, String what) {
        return RemoteMachines.coded(false, "not-found", "No E2B entry " + id + what + ".", Map.of());
    }

    private static void requireOwner(Connection c, String method) {
        if (c != null && c.principalId() != null) {
            throw new RpcException(-32003, "Forbidden", new LinkedHashMap<>(Map.of("code", "forbidden", "detail", method + " is for the host owner")));
        }
    }

    // ---- storage -------------------------------------------------------------------------------------

    static String account(String id) {
        return "cloudMachines." + id + ".apiKey";
    }

    /** The entries, in creation order. */
    @SuppressWarnings("unchecked")
    List<Entry<String, Map<String, Object>>> entries() {
        var out = new ArrayList<Entry<String, Map<String, Object>>>();
        for (var r : store.tx(db -> store.rows(db, "SELECT id, json FROM cloud_provider ORDER BY rowid"))) {
            if (Json.parse((String) r.get("json")) instanceof Map<?, ?> m && !m.containsKey("retiredFrom")) {
                out.add(Map.entry((String) r.get("id"), (Map<String, Object>) m));
            }
        }
        return out;
    }

    /**
     * {@code load_retired}: removed entries' keys kept for the reaper (row id,
     * the entry it was).
     */
    @SuppressWarnings("unchecked")
    List<Entry<String, String>> retired() {
        var out = new ArrayList<Entry<String, String>>();
        for (var r : store.tx(db -> store.rows(db, "SELECT id, json FROM cloud_provider ORDER BY rowid"))) {
            if (Json.parse((String) r.get("json")) instanceof Map<?, ?> m && m.get("retiredFrom") instanceof String from) {
                out.add(Map.entry((String) r.get("id"), from));
            }
        }
        return out;
    }

    /** Forget a retired key and its row once E2B has no sandbox of the entry left. */
    void dropRetired(String rowId) {
        try {
            secrets.delete(account(rowId));
        } catch (IOException e) {
            return;
        }
        store.tx(db -> store.exec(db, "DELETE FROM cloud_provider WHERE id = ?", rowId));
    }

    Map<String, Object> find(String id) {
        for (var e : entries()) {
            if (e.getKey().equals(id)) {
                return e.getValue();
            }
        }
        return null;
    }

    void save(String id, Map<String, Object> entry) {
        String json = Json.write(entry);
        store.tx(db -> store.exec(db, "INSERT INTO cloud_provider (id, json) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET json = excluded.json",
                id, json));
    }

    EventBus events() {
        return events;
    }

    /** The entry's saved key, or null. */
    String savedKey(String id) {
        return secrets.load(account(id));
    }

    /**
     * {@code note_key_rejected}: E2B rejected the entry's key; the entry shows
     * key-rejected until a working key is saved, and new sandboxes are refused
     * before any call.
     */
    void noteKeyRejected(String id) {
        var entry = find(id);
        if (entry == null || "key-rejected".equals(entry.get("state"))) {
            return;
        }
        var next = new LinkedHashMap<>(entry);
        next.put("state", "key-rejected");
        save(id, next);
        changed(Map.of("provider", toWire(id, next)));
    }

    // ---- E2B HTTP ------------------------------------------------------------------------------------

    static String apiUrl() {
        String v = System.getenv("INTENTD_E2B_API_URL");
        return (v == null || v.isBlank()
                ? DEFAULT_API_URL
                : v.strip())
                .replaceAll("/+$", "");
    }

    /**
     * {@code check_key}: one cheap read; a rejected key is key-rejected, other
     * failures api-error.
     */
    void checkKey(String key, String entry) {
        var request = HttpRequest.newBuilder(URI.create(apiUrl() + "/v2/sandboxes?limit=1"))
                .timeout(Duration.ofSeconds(30))
                .header("X-API-Key", key)
                .GET()
                .build();
        HttpResponse<String> response;
        try {
            response = http.send(request, BodyHandlers.ofString());
        } catch (IOException e) {
            throw unavailable("api-error", true, null, "E2B could not be reached: " + e.getClass().getSimpleName(), entry);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable("api-error", true, null, "E2B could not be reached", entry);
        }
        int status = response.statusCode();
        if (status == 401 || status == 403) {
            throw keyRejected(status, entry);
        }
        if (status / 100 != 2) {
            throw unavailable("api-error", status >= 500 || status == 429, status,
                    "E2B answered " + status + " to a read of its sandboxes", entry);
        }
    }

    /**
     * {@code published_sizes}: the sizes the release's template manifest
     * lists for this version, or null when it cannot be read.
     */
    List<String> publishedSizes() {
        String base = System.getenv("INTENTD_E2B_MANIFEST_BASE_URL");
        base = (base == null || base.isBlank()
                ? DEFAULT_MANIFEST_BASE_URL
                : base.strip())
                .replaceAll("/+$", "");
        var request = HttpRequest.newBuilder(URI.create(base + "/v" + Version.DAEMON + "/e2b-templates.json"))
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
        try {
            var response = http.send(request, BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2
                    || response.body().length() > 64 * 1024
                    || !(Json.parse(response.body()) instanceof Map<?, ?> m)
                    || !(m.get("sizes") instanceof List<?> sizes)) {
                return null;
            }
            var out = new ArrayList<String>();
            for (Object s : sizes) {
                if (s instanceof String id && E2B_SIZES.contains(id)) {
                    out.add(id);
                }
            }
            return out;
        } catch (IOException | RuntimeException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    // ---- wire ----------------------------------------------------------------------------------------

    static String template(Map<String, Object> entry, String size) {
        return entry.get("templateProject") + "/intent-node-" + size + ":" + Version.DAEMON;
    }

    /** {@code CloudMachineProvider}: never the key. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> toWire(String id, Map<String, Object> entry) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("provider", entry.getOrDefault("provider", E2B));
        m.put("name", entry.get("name"));
        m.put("state", entry.getOrDefault("state", "ready"));
        String size = (String) entry.getOrDefault("size", DEFAULT_SIZE);
        m.put("template", template(entry, size));
        m.put("agentProviders", agentProviders());
        var sizes = new ArrayList<Object>();
        for (Object s : (List<Object>) entry.getOrDefault("sizes", E2B_SIZES)) {
            sizes.add(sizeInfo((String) s));
        }
        m.put("sizes", sizes);
        m.put("size", size);
        m.put("idlePauseMinutes", entry.getOrDefault("idlePauseMinutes", 10L));
        m.put("pausedDeleteDays", entry.getOrDefault("pausedDeleteDays", 7L));
        m.put("configuredAt", entry.get("configuredAt"));
        m.put("templateProject", entry.getOrDefault("templateProject", DEFAULT_TEMPLATE_PROJECT));
        if (entry.get("checkedAt") != null) {
            m.put("checkedAt", entry.get("checkedAt"));
        }
        return m;
    }

    /**
     * The agent providers a sandbox runs: the INTENTD_E2B_AGENT_PROVIDERS
     * override, else the template's.
     */
    static List<Object> agentProviders() {
        String v = System.getenv("INTENTD_E2B_AGENT_PROVIDERS");
        var out = new ArrayList<Object>();
        for (String p : (v == null || v.isBlank()
                ? "claude-code,codex,pi"
                : v)
                .split(",")) {
            if (!p.isBlank()) {
                out.add(p.strip());
            }
        }
        return out;
    }

    void changed(Map<String, Object> data) {
        events.publish("cloudMachine:changed", "", data);
    }

    // ---- methods -------------------------------------------------------------------------------------

    private static String entryParam(Map<String, Object> p, String name) {
        Object v = p.get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof String s && s.getBytes(StandardCharsets.UTF_8).length <= MAX_ID_BYTES) {
            return s;
        }
        throw RpcException.invalidParams(name + " must be a string of at most " + MAX_ID_BYTES + " bytes");
    }

    private static Long rangeParam(Map<String, Object> p, String name, long min,
            long max) {
        Object v = p.get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof Long n && n >= min && n <= max) {
            return n;
        }
        throw RpcException.invalidParams(name + " must be an integer " + min + "-" + max);
    }

    private static boolean boolParam(Map<String, Object> p, String name) {
        Object v = p.get(name);
        if (v == null) {
            return false;
        }
        if (v instanceof Boolean b) {
            return b;
        }
        throw RpcException.invalidParams(name + " must be a boolean");
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> configure(Params params, Connection c) {
        requireOwner(c, "cloudMachines.configure");
        var p = params.raw();
        Object provider = p.get("provider");
        if (provider != null && !(provider instanceof String)) {
            throw RpcException.invalidParams("provider must be a string");
        }
        if (provider != null && !E2B.equals(provider)) {
            throw RpcException.invalidParams("this backend configures only E2B entries (provider \"e2b\")");
        }
        for (String other : List.of("projectId", "plans", "image", "teamId", "diskGiB", "instanceType",
                "region")) {
            if (p.get(other) != null) {
                throw RpcException.invalidParams(other + " is not an E2B setting; an E2B entry has none");
            }
        }
        String apiKey = null;
        if (p.get("apiKey") != null) {
            if (!(p.get("apiKey") instanceof String k)
                    || k.isBlank()
                    || k.length() > MAX_KEY_BYTES
                    || k.chars().anyMatch(Character::isISOControl)) {
                throw RpcException.invalidParams("apiKey must be a non-blank string of at most " + MAX_KEY_BYTES + " bytes");
            }
            apiKey = k.strip();
        }
        String size = null;
        if (p.get("size") != null) {
            if (!(p.get("size") instanceof String s)) {
                throw RpcException.invalidParams("size must be a string");
            }
            if (!ALL_SIZES.contains(s)) {
                throw RpcException.invalidParams("size must be one of \"2x4\", \"4x8\", \"8x16\", \"16x32\", \"4x16\", \"4x32\"");
            }
            size = s;
        }
        String project = null;
        if (p.get("templateProject") != null) {
            if (!(p.get("templateProject") instanceof String s)
                    || s.isEmpty()
                    || s.length() > MAX_PROJECT_BYTES
                    || !s.chars().allMatch(ch ->
                            ch < 128
                                    && (Character.isLetterOrDigit(ch)
                                            || ch == '-'
                                            || ch == '_'
                                            || ch == '.'))) {
                throw RpcException.invalidParams("templateProject must be an E2B project slug (letters, digits, '-', '_', '.')");
            }
            project = s;
        }
        String name = null;
        if (p.get("name") != null) {
            if (!(p.get("name") instanceof String raw)) {
                throw RpcException.invalidParams("name must be a string");
            }
            name = raw.strip();
            if (name.isEmpty() || name.getBytes(StandardCharsets.UTF_8).length > MAX_ENTRY_NAME_BYTES || name.chars().anyMatch(Character::isISOControl)) {
                throw RpcException.invalidParams("name must be 1-" + MAX_ENTRY_NAME_BYTES + " UTF-8 bytes with no control characters");
            }
        }
        String keyFrom = entryParam(p, "apiKeyFrom");
        if (apiKey != null && keyFrom != null) {
            throw RpcException.invalidParams("give apiKey or apiKeyFrom, not both");
        }
        Long idle = rangeParam(p, "idlePauseMinutes", 1, 1440);
        Long deleteDays = rangeParam(p, "pausedDeleteDays", 1, 30);
        boolean validateOnly = boolParam(p, "validateOnly");
        String requested = entryParam(p, "cloudMachineId");
        var entries = entries();
        String id;
        Map<String, Object> saved;
        if (requested != null) {
            saved = find(requested);
            if (saved == null) {
                throw entryNotFound(requested, "");
            }
            id = requested;
        } else if (name != null) {
            id = null;
            saved = null;
        } else {
            id = LEGACY_ENTRY;
            saved = find(LEGACY_ENTRY);
        }
        if (size != null && !E2B_SIZES.contains(size)) {
            throw RpcException.invalidParams("E2B entries offer the sizes \"2x4\", \"4x8\", \"8x16\", \"16x32\", not \"" + size + "\"");
        }
        boolean creating = saved == null;
        if (creating && entries.size() >= MAX_ENTRIES) {
            throw RpcException.invalidParams("at most " + MAX_ENTRIES + " cloud machine entries can be set up");
        }
        if (name == null) {
            if (saved != null) {
                name = (String) saved.get("name");
            } else {
                // The first of "E2B", "E2B 2", ... no other entry has.
                int n = 1;
                while (true) {
                    String candidate = n == 1 ? E2B_NAME : E2B_NAME + " " + n;
                    String lower = candidate.toLowerCase(Locale.ROOT);
                    if (entries.stream().noneMatch(e -> !e.getKey().equals(id) && String.valueOf(e.getValue().get("name"))
                            .toLowerCase(Locale.ROOT)
                            .equals(lower))) {
                        name = candidate;
                        break;
                    }
                    n++;
                }
            }
        }
        String finalName = name;
        if (entries.stream().anyMatch(e -> !e.getKey().equals(id) && String.valueOf(e.getValue().get("name"))
                .toLowerCase(Locale.ROOT)
                .equals(finalName.toLowerCase(Locale.ROOT)))) {
            throw RpcException.invalidParams("an entry named \"" + name + "\" already exists");
        }
        String copied = null;
        if (keyFrom != null) {
            if (find(keyFrom) == null) {
                throw entryNotFound(keyFrom, "");
            }
            if (keyFrom.equals(id)) {
                throw RpcException.invalidParams("apiKeyFrom must name another entry");
            }
            copied = secrets.load(account(keyFrom));
            if (copied == null) {
                throw entryNotFound(keyFrom, " with a saved key");
            }
        }
        var next = saved == null ? new LinkedHashMap<String, Object>() : new LinkedHashMap<>(saved);
        next.put("provider", E2B);
        next.put("name", name);
        next.putIfAbsent("size", DEFAULT_SIZE);
        next.putIfAbsent("idlePauseMinutes", 10L);
        next.putIfAbsent("pausedDeleteDays", 7L);
        next.putIfAbsent("templateProject", DEFAULT_TEMPLATE_PROJECT);
        next.putIfAbsent("state", "ready");
        if (size != null) {
            next.put("size", size);
        }
        if (idle != null) {
            next.put("idlePauseMinutes", idle);
        }
        if (deleteDays != null) {
            next.put("pausedDeleteDays", deleteDays);
        }
        if (project != null) {
            next.put("templateProject", project);
        }
        String given = apiKey != null ? apiKey : copied;
        String key = given != null
                ? given
                : !creating ? secrets.load(account(id)) : null;
        if (key == null) {
            throw notConfigured(id);
        }
        // The key is tested before anything is saved, whenever one is given or with validateOnly.
        if (given != null || validateOnly) {
            checkKey(key, id);
            next.put("checkedAt", Ids.now());
        }
        boolean checkTemplate = validateOnly
                || given != null
                || size != null
                || project != null
                || creating;
        if (checkTemplate) {
            var published = publishedSizes();
            if (published != null) {
                next.put("sizes", published);
                next.put("sizesVerified", true);
            } else if (!(next.get("sizes") instanceof List<?>)) {
                // The fallback while the manifest cannot be read: every size (the create is the real check).
                next.put("sizes", E2B_SIZES);
                next.put("sizesVerified", false);
            }
            boolean verified = Boolean.TRUE.equals(next.get("sizesVerified"));
            if (verified && !((List<Object>) next.get("sizes")).contains(next.get("size"))) {
                throw templateMissing(template(next, (String) next.get("size")), id);
            }
        }
        if (validateOnly) {
            var wire = toWire(creating ? "" : id, next);
            wire.put("state", "ready");
            return Map.of("provider", wire);
        }
        String newId = id != null ? id : "e2b-" + UUID.randomUUID()
                .toString()
                .substring(0, 8);
        if (creating) {
            next.put("configuredAt", Ids.now());
        }
        // The key goes first: an entry is never saved without one.
        if (given != null) {
            try {
                secrets.store(account(newId), given);
            } catch (IOException e) {
                throw RpcException.internal("could not save the entry's key: " + e.getMessage());
            }
        }
        boolean renamed = !creating && saved != null && !Objects.equals(saved.get("name"), next.get("name"));
        save(newId, next);
        var wire = toWire(newId, next);
        changed(new LinkedHashMap<>(Map.of("provider", wire)));
        var m = machines;
        if (m != null && (creating || renamed)) {
            // A new or renamed entry changes the machine list.
            m.announceOrder(null);
        }
        return Map.of("provider", wire);
    }

    private Map<String, Object> list(Connection c) {
        if (c != null && c.principalId() != null && !"member".equals(String.valueOf(c.principalId()))) {
            // Guests get none of these methods; members see the entries (machines come with sandboxes).
        }
        var providers = new ArrayList<Object>();
        for (var e : entries()) {
            providers.add(toWire(e.getKey(), e.getValue()));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("providers", providers);
        var machines = new ArrayList<Object>();
        for (var row : store.tx(db -> store.rows(db, "SELECT * FROM exposed_machine WHERE cloud_json IS NOT NULL ORDER BY added_at, id"))) {
            machines.add(RemoteMachines.machineJson(row));
        }
        out.put("machines", machines);
        return out;
    }

    private Map<String, Object> remove(Params params, Connection c) {
        requireOwner(c, "cloudMachines.remove");
        var p = params.raw();
        Object provider = p.get("provider");
        if (provider != null && !(provider instanceof String)) {
            throw RpcException.invalidParams("provider must be a string");
        }
        String id = entryParam(p, "cloudMachineId");
        if (id == null) {
            id = LEGACY_ENTRY;
        }
        boolean stopAgents = boolParam(p, "stopAgents");
        String asked = id;
        var raw = store.tx(db -> store.rows(db, "SELECT json FROM cloud_provider WHERE id = ?", asked));
        if (!raw.isEmpty() && Json.parse((String) raw.getFirst().get("json")) instanceof Map<?, ?> rm && rm.containsKey("retiredFrom")) {
            // A removed entry's key kept for the reaper names no entry.
            return new LinkedHashMap<>(Map.of("ok", true, "unconfirmedStops", new ArrayList<>()));
        }
        var saved = find(id);
        if (provider != null && saved != null && !provider.equals(saved.getOrDefault("provider", E2B))) {
            throw RpcException.invalidParams("the entry " + id + " is a E2B entry, not " + provider);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("unconfirmedStops", new ArrayList<>());
        var s = starts;
        var rows = s == null ? List.<String>of() : s.entryMachines(id);
        int starting = s == null ? 0 : s.entryStarts(id);
        if (saved == null && rows.isEmpty() && secrets.load(account(id)) == null) {
            return out;
        }
        if ((!rows.isEmpty() || starting > 0) && !stopAgents) {
            int running = rows.size() + starting;
            String name = saved == null ? E2B_NAME : String.valueOf(saved.get("name"));
            throw RemoteMachines.coded(false, "machine-in-use", running + " remote agent(s) still run on " + name + "; stop them or pass stopAgents: true.",
                    Map.of("runningAgents", (long) running));
        }
        // Order matters, so no sandbox outlives the key that can delete it: forget the settings (new
        // starts are refused; a start past create deletes its own sandbox), wait for the entry's starts,
        // stop and delete its sandboxes, clear the entry on its agents, then forget the key, keeping it
        // hidden for the reaper while E2B still has a sandbox of the entry.
        String key = secrets.load(account(id));
        String gone = id;
        store.tx(db -> store.exec(db, "DELETE FROM cloud_provider WHERE id = ?", gone));
        if (s != null) {
            s.waitEntryStarts(id);
            var unconfirmed = new ArrayList<Object>();
            for (String machineId : s.entryMachines(id)) {
                if (s.kill(machineId).get("unconfirmedStops") instanceof List<?> l) {
                    unconfirmed.addAll(l);
                }
            }
            out.put("unconfirmedStops", unconfirmed);
            s.forgetEntryOnAgents(id);
        }
        if (key != null && new E2bClient(key, id).sandboxesLeft(store.daemonId(), id)) {
            String retiredId = "retired-" + E2B + "-" + UUID.randomUUID()
                    .toString()
                    .replace("-", "")
                    .substring(0, 12);
            var row = new LinkedHashMap<String, Object>(saved == null ? Map.of() : saved);
            row.put("retiredFrom", id);
            try {
                secrets.store(account(retiredId), key);
            } catch (IOException e) {
                throw RpcException.internal("could not keep the removed entry's key: " + e.getMessage());
            }
            save(retiredId, row);
            LOG.info("cloud machines: E2B kept a sandbox of a removed entry; its key stays for the reaper");
        }
        try {
            secrets.delete(account(id));
        } catch (IOException e) {
            throw RpcException.internal("could not forget the entry's key: " + e.getMessage());
        }
        changed(new LinkedHashMap<>(Map.of("providerId", id, "removed", true)));
        var m = machines;
        if (m != null) {
            m.forgetCloudEntry(id);
        }
        return out;
    }

    private Object unknownMachine(Params params, Connection c, String what) {
        requireOwner(c, "cloudMachines." + what);
        if (!(params.raw().get("machineId") instanceof String id) || id.isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: machineId");
        }
        var rows = store.tx(db -> store.rows(db, "SELECT id FROM exposed_machine WHERE id = ? AND cloud_json IS NOT NULL", id));
        var s = starts;
        if (rows.isEmpty() || s == null) {
            throw RemoteMachines.coded(false, "not-found", "No cloud machine " + id + ".", Map.of());
        }
        return what.equals("pause") ? s.pause(id) : s.kill(id);
    }

    /** The machine list (set by RemoteAgents.useCloudMachines). */
    volatile RemoteMachines machines;

    /** The sandbox lifecycle (set by RemoteAgents.useCloudMachines). */
    volatile CloudStarts starts;
}
