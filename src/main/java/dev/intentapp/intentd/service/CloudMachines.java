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
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.logging.Logger;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.NodeLedger;
import dev.intentapp.intentd.store.Store;

/**
 * Cloud machines, first slice (nodes.md "Cloud machines"; intentd {@code
 * intent-svc-remote/src/cloud}): the owner's named E2B entries. {@code
 * cloudMachines.configure} creates or updates one (name, key, size, idle
 * pause and paused-delete days, template project), testing the key with one
 * E2B read and the size against the release's template manifest before it
 * saves anything; {@code list} returns the entries (keys never), {@code
 * remove} drops one with its key. The key lives in the secret store under
 * {@code cloudMachines.<id>.apiKey}; the entry under {@code cloud_machine_provider}.
 *
 * <p>The providers are E2B, Northflank, Agent37 and Vercel; sandboxes start,
 * pause, resume and are killed through {@link CloudStarts}.
 */
final class CloudMachines {
    private static final Logger LOG = Logger.getLogger(CloudMachines.class.getName());

    static final String E2B = "e2b";
    static final String LEGACY_ENTRY = "e2b";
    static final String E2B_NAME = "E2B";
    static final String DEFAULT_TEMPLATE_PROJECT = "intent";
    static final List<String> E2B_SIZES = List.of("2x4", "4x8", "8x16", "16x32");
    static final List<String> ALL_SIZES = List.of("2x4", "4x8", "8x16", "16x32", "4x16", "4x32",
            "6x10");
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
        return unavailable(reason, retryable, status, message, entry, E2B);
    }

    /** {@code cloud_machine_unavailable} of {@code provider}'s adapter. */
    static RpcException unavailable(String reason, boolean retryable, Integer status,
            String message, String entry, String provider) {
        boolean internal = !List.of("not-configured", "key-rejected", "entry-required", "project-missing", "permission-denied").contains(reason);
        var extra = new LinkedHashMap<String, Object>();
        extra.put("provider", provider);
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
        return unavailable("not-configured", false, null, "This cloud machine is not set up on this backend: add one with an API key in Settings → Nodes.", entry);
    }

    static RpcException keyRejected(Integer status, String entry) {
        return unavailable("key-rejected", false, status, "E2B rejected the saved API key: save a working key for this E2B entry in Settings → Nodes.", entry);
    }

    /** {@code key_rejected_by}: the provider's own words for a rejected key. */
    static RpcException keyRejectedBy(String provider, Integer status, String entry) {
        String message = switch (provider) {
            case "northflank" -> "Northflank rejected the saved API token: save a working token for this Northflank entry in Settings → Nodes.";
            case "agent37" -> "Agent37 rejected the saved API key: save a working key for this Agent37 entry in Settings → Nodes.";
            case "vercel" -> "Vercel rejected the saved access token: save a working token for this Vercel entry in Settings → Nodes.";
            case "nomac" -> "NoMac rejected the saved API key: save a working key for this NoMac entry in Settings → Nodes.";
            default -> "E2B rejected the saved API key: save a working key for this E2B entry in Settings → Nodes.";
        };
        return unavailable("key-rejected", false, status, message, entry, provider);
    }

    /**
     * {@code project_missing}: the Northflank or Vercel project does not exist
     * or the token cannot see it.
     */
    static RpcException projectMissing(String provider, Integer status, String entry) {
        return unavailable("project-missing", false, status, provider.equals(VercelClient.KIND) ? "Vercel has no project with this entry's project id in its team, or the token cannot see it: check the team and project ids in Settings → Nodes." : "Northflank has no project with this entry's project id, or the token cannot see it: check the project id in Settings → Nodes.",
                entry, provider);
    }

    /** {@code permission_denied}: the provider refused {@code action} for the key. */
    static RpcException permissionDenied(String provider, String action, Integer status,
            String entry) {
        String message = switch (provider) {
            case "agent37" -> "Agent37 refused " + action + " for the saved key: its IP allowlist does not include this backend's address. Allow it at Agent37, or save another key in Settings → Nodes.";
            case "vercel" -> "Vercel refused " + action + " for the saved token: give it access to the entry's team and the sandboxes of its project, then save it in Settings → Nodes.";
            case "nomac" -> "NoMac refused " + action + " for the saved key: give the key access to Macs and drives, then save it in Settings → Nodes.";
            default -> "The Northflank token lacks the permission for " + action + ": give it access to the project's services, volumes, tags and command execution, then save it in Settings → Nodes.";
        };
        var e = unavailable("permission-denied", false, status, message, entry, provider);
        if (e.data() instanceof Map<?, ?> d) {
            @SuppressWarnings("unchecked")
            var m = (Map<String, Object>) d;
            m.put("action", action);
        }
        return e;
    }

    static String providerName(String provider) {
        return switch (provider) {
            case "vercel" -> "Vercel";
            case "northflank" -> "Northflank";
            case "agent37" -> "Agent37";
            case "nomac" -> "NoMac";
            default -> "E2B";
        };
    }

    static RpcException templateMissing(String template, String entry) {
        return unavailable("template-missing", false, null, "E2B has no template " + template + " for this backend's Intent version; no sandbox was left behind. Pick another size, or update Intent.",
                entry);
    }

    static RpcException entryNotFound(String id, String what) {
        return RemoteMachines.coded(false, "not-found", "No cloud machine entry " + id + what + ".", Map.of());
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
        for (var r : store.tx(db -> store.rows(db, "SELECT id, config_json AS json FROM cloud_machine_provider ORDER BY rowid"))) {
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
        for (var r : store.tx(db -> store.rows(db, "SELECT id, config_json AS json FROM cloud_machine_provider ORDER BY rowid"))) {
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
        store.tx(db -> store.exec(db, "DELETE FROM cloud_machine_provider WHERE id = ?", rowId));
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
        store.tx(db -> store.exec(db, "INSERT INTO cloud_machine_provider (id, config_json, updated_at) VALUES (?, ?, ?) " + "ON CONFLICT(id) DO UPDATE SET config_json = excluded.config_json, updated_at = excluded.updated_at",
                id, json, Ids.now()));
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

    private static String vercelParam(Map<String, Object> p, String name, Predicate<String> valid,
            String rule) {
        Object v = p.get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof String s && valid.test(s)) {
            return s;
        }
        throw RpcException.invalidParams(name + " must be " + rule);
    }

    /**
     * {@code vercel_client}: entry {@code entry}'s Vercel client with {@code
     * key}.
     */
    @SuppressWarnings("unchecked")
    static VercelClient vercelClient(Map<String, Object> entry, String key, String id) {
        var v = (Map<String, Object>) entry.get("vercel");
        return new VercelClient(key, (String) v.get("teamId"),
                (String) v.get("projectId"), id);
    }

    /**
     * {@code northflank_client}: entry {@code entry}'s Northflank client with
     * {@code key}.
     */
    @SuppressWarnings("unchecked")
    static NorthflankClient northflankClient(Map<String, Object> entry, String key, String id) {
        var nf = (Map<String, Object>) entry.get("northflank");
        var plans = new LinkedHashMap<String, String>();
        if (nf.get("plans") instanceof Map<?, ?> m) {
            m.forEach((k, v) -> plans.put(String.valueOf(k), String.valueOf(v)));
        }
        int disk = nf.get("diskGiB") instanceof Number n ? n.intValue() : NorthflankClient.DEFAULT_DISK_GIB;
        return new NorthflankClient(key, (String) nf.get("projectId"), plans, disk,
                id);
    }

    /**
     * The deployment plan of {@code size} on a Northflank entry: the owner's,
     * else the default.
     */
    @SuppressWarnings("unchecked")
    static String northflankPlan(Map<String, Object> nf, String size) {
        if (nf.get("plans") instanceof Map<?, ?> m && m.get(size) instanceof String plan) {
            return plan;
        }
        return NorthflankClient.DEFAULT_PLANS.get(size);
    }

    /**
     * {@code check_northflank}: the project (reading its region), each size's
     * plan (it exists with the size's vCPU and memory), the image tag, and the
     * service list the reaper needs.
     */
    @SuppressWarnings("unchecked")
    private static void checkNorthflank(Map<String, Object> next, String key, String id) {
        var nf = (Map<String, Object>) next.get("northflank");
        var client = northflankClient(next, key, id);
        nf.put("region", client.projectRegion());
        var available = client.plans();
        for (String size : NorthflankClient.SIZES) {
            String plan = northflankPlan(nf, size);
            double[] info = available.get(plan);
            if (info == null || Math.abs(info[0] - vcpu(size)) >= 0.01 || (long) info[1] != memoryMib(size)) {
                throw RpcException.invalidParams("plans."
                        + size
                        + ": Northflank has no deployment plan "
                        + plan
                        + " with "
                        + vcpu(size)
                        + " vCPU and "
                        + memoryMib(size) / 1024
                        + " GiB");
            }
        }
        String ref = nf.get("image") + ":" + Version.DAEMON;
        if (!client.imageExists(ref)) {
            throw unavailable("template-missing", false, null, "The image " + ref + " for this backend's Intent version does not exist or is not public; no service was started. Update Intent, or set another image.",
                    id, NorthflankClient.KIND);
        }
        client.checkServices();
    }

    /**
     * {@code check_agent37}: the template for this backend's version (imported
     * when missing), then the instance list.
     */
    private static void checkAgent37(String key, String id) {
        var client = new Agent37Client(key, "default", "us", Agent37Client.DEFAULT_DISK_GIB, id);
        String image = Agent37Client.imageRef(Version.DAEMON);
        if (!client.imageReady(image)) {
            throw unavailable("template-missing", false, null, "Agent37 could not import the image " + image + " for this backend's Intent version; no instance was started. Update Intent.",
                    id, Agent37Client.KIND);
        }
        client.checkKey();
    }

    /**
     * What a create asks the provider to start: the template, except on Agent37
     * (the image it imports).
     */
    static String startImage(Map<String, Object> entry, String size) {
        return entry.get("agent37") instanceof Map<?, ?> ? Agent37Client.imageRef(Version.DAEMON) : wireTemplate(entry, size);
    }

    private static String pick(Map<String, Object> p, String name, List<String> allowed) {
        Object v = p.get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof String s && allowed.contains(s)) {
            return s;
        }
        throw RpcException.invalidParams(name + " must be one of " + String.join(", ",
                allowed.stream()
                       .map(a -> "\"" + a + "\"")
                       .toList()));
    }

    /** A row's saved json (a retired key's row too), or null. */
    @SuppressWarnings("unchecked")
    Map<String, Object> rawEntry(String rowId) {
        var rows = store.tx(db -> store.rows(db, "SELECT config_json AS json FROM cloud_machine_provider WHERE id = ?", rowId));
        return rows.isEmpty()
                ? null
                : Json.parse((String) rows.getFirst().get("json")) instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
    }

    /**
     * What a new sandbox of {@code size} starts from: the E2B template or the
     * Vercel image.
     */
    @SuppressWarnings("unchecked")
    static String wireTemplate(Map<String, Object> entry, String size) {
        if (NomacClient.KIND.equals(entry.get("provider"))) {
            return Version.DAEMON;
        }
        if (entry.get("northflank") instanceof Map<?, ?> nf) {
            return nf.get("image") + ":" + Version.DAEMON;
        }
        if (entry.get("agent37") instanceof Map<?, ?>) {
            return Agent37Client.templateName(Agent37Client.imageRef(Version.DAEMON));
        }
        return entry.get("vercel") instanceof Map<?, ?> v ? v.get("image") + ":" + Version.DAEMON : template(entry, size);
    }

    /** The cloud API of entry {@code entry} with {@code key}. */
    static CloudApi client(Map<String, Object> entry, String key, String id) {
        if (entry != null && NomacClient.KIND.equals(entry.get("provider"))) {
            return new NomacClient(key, id);
        }
        if (entry != null && entry.get("northflank") instanceof Map<?, ?>) {
            return northflankClient(entry, key, id);
        }
        if (entry != null && entry.get("agent37") instanceof Map<?, ?> a) {
            return new Agent37Client(key, String.valueOf(a.get("instanceType")), String.valueOf(a.get("region")),
                    a.get("diskGiB") instanceof Number n ? n.intValue() : Agent37Client.DEFAULT_DISK_GIB, id);
        }
        return entry != null && entry.get("vercel") instanceof Map<?, ?>
                ? vercelClient(entry, key, id)
                : new E2bClient(key, id);
    }

    /**
     * {@code check_nomac}: the key, the drive list the reaper needs, then the
     * macOS intentd release for this backend's version.
     */
    private static void checkNomac(String key, String id) {
        var client = new NomacClient(key, id);
        client.checkKey();
        if (!client.imageReady(Version.DAEMON)) {
            throw unavailable("template-missing", false, null, "intentd " + Version.DAEMON + " has no macOS release for a NoMac Mac to install; no Mac was started. Update Intent.", id,
                    NomacClient.KIND);
        }
    }

    /**
     * {@code check_vercel}: the project's sandbox list (the token, team and
     * project, and what the reaper needs), then the image tag.
     */
    @SuppressWarnings("unchecked")
    private static void checkVercel(Map<String, Object> next, String key, String id) {
        var client = vercelClient(next, key, id);
        client.checkKey();
        String ref = ((Map<String, Object>) next.get("vercel")).get("image") + ":" + Version.DAEMON;
        if (!client.imageReady(ref)) {
            throw unavailable("template-missing", false, null, "Vercel has no image " + ref + " for this backend's Intent version; no sandbox was started. Update Intent, or set another image.",
                    id, VercelClient.KIND);
        }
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
        var vercel = entry.get("vercel") instanceof Map<?, ?> v ? (Map<String, Object>) v : null;
        var nf = entry.get("northflank") instanceof Map<?, ?> v ? (Map<String, Object>) v : null;
        var a37 = entry.get("agent37") instanceof Map<?, ?> v ? (Map<String, Object>) v : null;
        boolean nomac = NomacClient.KIND.equals(entry.get("provider"));
        m.put("template", wireTemplate(entry, size));
        m.put("agentProviders", agentProviders());
        var sizes = new ArrayList<Object>();
        for (Object s : (List<Object>) entry.getOrDefault("sizes", E2B_SIZES)) {
            if (vercel != null
                    || nf != null
                    || a37 != null
                    || nomac) {
                var info = new LinkedHashMap<String, Object>();
                info.put("id", s);
                info.put("vcpu", (long) vcpu((String) s));
                info.put("memoryMiB", memoryMib((String) s));
                if (nf != null) {
                    String plan = northflankPlan(nf, (String) s);
                    if (plan == null) {
                        continue;
                    }
                    info.put("deploymentPlan", plan);
                }
                sizes.add(info);
            } else {
                sizes.add(sizeInfo((String) s));
            }
        }
        m.put("sizes", sizes);
        m.put("size", size);
        m.put("idlePauseMinutes", entry.getOrDefault("idlePauseMinutes", 10L));
        m.put("pausedDeleteDays", entry.getOrDefault("pausedDeleteDays", 7L));
        m.put("configuredAt", entry.get("configuredAt"));
        if (a37 != null) {
            var settings = new LinkedHashMap<String, Object>();
            settings.put("instanceType", a37.get("instanceType"));
            settings.put("region", a37.get("region"));
            settings.put("diskGiB", a37.get("diskGiB"));
            m.put("agent37", settings);
        } else if (nf != null) {
            var settings = new LinkedHashMap<String, Object>();
            settings.put("projectId", nf.get("projectId"));
            settings.put("region", nf.getOrDefault("region", ""));
            settings.put("image", nf.get("image"));
            var plans = new LinkedHashMap<String, Object>();
            for (String sz : NorthflankClient.SIZES) {
                plans.put(sz, northflankPlan(nf, sz));
            }
            settings.put("plans", plans);
            long disk = nf.get("diskGiB") instanceof Number n ? n.longValue() : NorthflankClient.DEFAULT_DISK_GIB;
            settings.put("diskGiB", Math.max(disk, NorthflankClient.MIN_DISK_GIB));
            m.put("northflank", settings);
        } else if (vercel != null) {
            var settings = new LinkedHashMap<String, Object>();
            settings.put("teamId", vercel.get("teamId"));
            settings.put("projectId", vercel.get("projectId"));
            settings.put("image", vercel.get("image"));
            m.put("vercel", settings);
        } else if (nomac) {
            // No provider-specific settings.
        } else {
            m.put("templateProject", entry.getOrDefault("templateProject", DEFAULT_TEMPLATE_PROJECT));
        }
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
        if (provider != null && !List.of(E2B, "northflank", "agent37", VercelClient.KIND, NomacClient.KIND).contains(provider)) {
            throw RpcException.invalidParams("provider must be \"e2b\", \"northflank\", \"agent37\", \"vercel\" or \"nomac\"");
        }
        String instanceType = pick(p, "instanceType", Agent37Client.INSTANCE_TYPES);
        String a37Region = pick(p, "region", Agent37Client.REGIONS);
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
                throw RpcException.invalidParams("size must be one of \"2x4\", \"4x8\", \"8x16\", \"16x32\", \"4x16\", \"4x32\", \"6x10\"");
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
            if (provider != null && !provider.equals(saved.getOrDefault("provider", E2B))) {
                throw RpcException.invalidParams("the entry " + requested + " is a " + providerName((String) saved.getOrDefault("provider", E2B)) + " entry; its provider never changes");
            }
            id = requested;
        } else if (name != null) {
            id = null;
            saved = null;
        } else if (provider != null && !E2B.equals(provider)) {
            throw RpcException.invalidParams("a new " + providerName((String) provider) + " entry needs a name");
        } else {
            id = LEGACY_ENTRY;
            saved = find(LEGACY_ENTRY);
        }
        String kind = saved != null
                ? (String) saved.getOrDefault("provider", E2B)
                : provider != null ? (String) provider : E2B;
        boolean vercel = kind.equals(VercelClient.KIND);
        boolean northflank = kind.equals(NorthflankClient.KIND);
        boolean agent37 = kind.equals(Agent37Client.KIND);
        boolean nomac = kind.equals(NomacClient.KIND);
        String providerLabel = providerName(kind);
        String teamId = null;
        String projectId = null;
        String image = null;
        Map<String, String> plans = null;
        if (northflank) {
            projectId = vercelParam(p, "projectId", NorthflankClient::validId, "a Northflank id: 3-100 letters, digits and single hyphens");
            if (p.get("plans") != null) {
                if (!(p.get("plans") instanceof Map<?, ?> given)) {
                    throw RpcException.invalidParams("plans must be an object from size to plan id");
                }
                plans = new LinkedHashMap<>();
                for (var e : given.entrySet()) {
                    String sz = String.valueOf(e.getKey());
                    if (!NorthflankClient.SIZES.contains(sz)) {
                        throw RpcException.invalidParams("plans: Northflank entries offer the sizes \"2x4\", \"4x8\" and \"8x16\", not \"" + sz + "\"");
                    }
                    if (!(e.getValue() instanceof String plan) || plan.length() > 64 || !NorthflankClient.validId(plan)) {
                        throw RpcException.invalidParams("plans." + sz + ": a Northflank deployment plan id");
                    }
                    plans.put(sz, plan);
                }
            }
            if (p.get("image") != null) {
                if (!(p.get("image") instanceof String i) || !NorthflankClient.validRepository(i)) {
                    throw RpcException.invalidParams("image must be an image repository without a tag or digest");
                }
                image = i;
            }
        }
        if (vercel) {
            teamId = vercelParam(p, "teamId", VercelClient::validTeamId, "a Vercel team id: team_ and then 1-64 letters or digits");
            projectId = vercelParam(p, "projectId", VercelClient::validProjectId, "a Vercel project id: prj_ and then 1-64 letters or digits");
            image = "".equals(p.get("image")) ? VercelClient.DEFAULT_IMAGE : vercelParam(p, "image", VercelClient::validImage, "a Vercel Container Registry repository without a tag: <team>/<project>/<repository>, or <repository>");
        }
        Long diskGiB = null;
        if (p.get("diskGiB") != null && agent37) {
            diskGiB = rangeParam(p, "diskGiB", Agent37Client.MIN_DISK_GIB, Agent37Client.MAX_DISK_GIB);
        } else if (p.get("diskGiB") != null) {
            if (!northflank) {
                throw RpcException.invalidParams("diskGiB is a Northflank or Agent37 setting; a"
                        + (kind.equals(E2B) ? "n " : " ")
                        + providerLabel
                        + " entry has none");
            }
            if (!(p.get("diskGiB") instanceof Long d) || d < NorthflankClient.MIN_DISK_GIB || d > NorthflankClient.MAX_DISK_GIB) {
                throw RpcException.invalidParams("diskGiB must be an integer 6-500: a Northflank volume is at least 6 GiB");
            }
            diskGiB = d;
        }
        if (!kind.equals(E2B) && project != null) {
            throw RpcException.invalidParams("templateProject is an E2B setting; a " + providerLabel + " entry has none");
        }
        if (!northflank && p.get("plans") != null) {
            throw RpcException.invalidParams("plans is a Northflank setting; a " + providerLabel + " entry has none");
        }
        if (!vercel
                && !northflank
                && (p.get("projectId") != null || p.get("image") != null)) {
            throw RpcException.invalidParams("projectId and image are Northflank or Vercel settings; a " + providerLabel + " entry has none");
        }
        if (!vercel && p.get("teamId") != null) {
            throw RpcException.invalidParams("teamId is a Vercel setting; a " + providerLabel + " entry has none");
        }
        if (!agent37 && (instanceType != null || a37Region != null)) {
            throw RpcException.invalidParams("instanceType and region are Agent37 settings; a " + providerLabel + " entry has none");
        }
        List<String> offered = vercel
                ? VercelClient.SIZES
                : northflank
                        ? NorthflankClient.SIZES
                        : agent37 ? Agent37Client.SIZES : nomac ? NomacClient.SIZES : E2B_SIZES;
        if (size != null && !offered.contains(size)) {
            throw RpcException.invalidParams(providerLabel
                    + " entries offer the sizes "
                    + String.join(", ",
                            offered.stream()
                                   .map(o -> "\"" + o + "\"")
                                   .toList())
                    + ", not \""
                    + size
                    + "\"");
        }
        boolean creating = saved == null;
        if (creating && northflank && projectId == null) {
            throw RpcException.invalidParams("a new Northflank entry needs projectId");
        }
        if (creating && vercel && (teamId == null || projectId == null)) {
            throw RpcException.invalidParams("a new Vercel entry needs teamId and projectId");
        }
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
            if (!kind.equals(find(keyFrom).getOrDefault("provider", E2B))) {
                throw RpcException.invalidParams("apiKeyFrom must name another " + providerLabel + " entry");
            }
            copied = secrets.load(account(keyFrom));
            if (copied == null) {
                throw entryNotFound(keyFrom, " with a saved key");
            }
        }
        var next = saved == null ? new LinkedHashMap<String, Object>() : new LinkedHashMap<>(saved);
        next.put("provider", kind);
        next.put("name", name);
        next.putIfAbsent("size", nomac ? NomacClient.DEFAULT_SIZE : DEFAULT_SIZE);
        next.putIfAbsent("idlePauseMinutes", 10L);
        next.putIfAbsent("pausedDeleteDays", 7L);
        next.putIfAbsent("templateProject",
                vercel || northflank || agent37 || nomac
                        ? ""
                        : DEFAULT_TEMPLATE_PROJECT);
        if (nomac && creating) {
            next.put("sizes", NomacClient.SIZES);
            next.put("sizesVerified", true);
        }
        if (agent37) {
            var old = next.get("agent37") instanceof Map<?, ?> v ? (Map<String, Object>) v : Map.<String, Object>of();
            if (creating) {
                next.put("sizes", Agent37Client.SIZES);
                next.put("sizesVerified", true);
            }
            var settings = new LinkedHashMap<String, Object>();
            settings.put("instanceType", instanceType != null ? instanceType : old.getOrDefault("instanceType", "default"));
            settings.put("region", a37Region != null ? a37Region : old.getOrDefault("region", "us"));
            settings.put("diskGiB", diskGiB != null ? diskGiB : old.getOrDefault("diskGiB", (long) Agent37Client.DEFAULT_DISK_GIB));
            if (!Agent37Client.regionAllows((String) settings.get("instanceType"), (String) settings.get("region"))) {
                throw RpcException.invalidParams("Agent37 runs "
                        + settings.get("instanceType")
                        + " instances only in \"us\"; region \""
                        + settings.get("region")
                        + "\" needs instanceType \"vm\"");
            }
            next.put("agent37", settings);
        }
        if (northflank) {
            var old = next.get("northflank") instanceof Map<?, ?> v ? (Map<String, Object>) v : Map.<String, Object>of();
            if (creating) {
                next.put("sizes", NorthflankClient.SIZES);
                next.put("sizesVerified", true);
            }
            if (!creating
                    && projectId != null
                    && !projectId.equals(old.get("projectId"))
                    && starts != null) {
                int running = starts.entryMachines(id).size() + starts.entryStarts(id);
                if (running > 0) {
                    throw RemoteMachines.coded(false, "machine-in-use", running + " remote agent(s) still run on " + name + "; stop them or pass stopAgents: true.",
                            Map.of("runningAgents", (long) running));
                }
            }
            var settings = new LinkedHashMap<String, Object>();
            settings.put("projectId", projectId != null ? projectId : old.get("projectId"));
            settings.put("region", old.getOrDefault("region", ""));
            settings.put("image", image != null ? image : old.getOrDefault("image", NorthflankClient.DEFAULT_IMAGE));
            var mergedPlans = new TreeMap<String, Object>(old.get("plans") instanceof Map<?, ?> op ? (Map<String, Object>) op : Map.of());
            if (plans != null) {
                mergedPlans.putAll(plans);
            }
            settings.put("plans", mergedPlans);
            settings.put("diskGiB", diskGiB != null ? diskGiB : old.getOrDefault("diskGiB", (long) NorthflankClient.DEFAULT_DISK_GIB));
            next.put("northflank", settings);
        }
        next.putIfAbsent("state", "ready");
        if (vercel) {
            var old = next.get("vercel") instanceof Map<?, ?> v ? (Map<String, Object>) v : Map.<String, Object>of();
            if (creating) {
                next.put("sizes", VercelClient.SIZES);
                next.put("sizesVerified", true);
            }
            boolean moved = !creating
                    && (teamId != null && !teamId.equals(old.get("teamId"))
                            || projectId != null && !projectId.equals(old.get("projectId")));
            if (moved && starts != null) {
                int running = starts.entryMachines(id).size() + starts.entryStarts(id);
                if (running > 0) {
                    throw RemoteMachines.coded(false, "machine-in-use", running + " remote agent(s) still run on " + name + "; stop them or pass stopAgents: true.",
                            Map.of("runningAgents", (long) running));
                }
            }
            var settings = new LinkedHashMap<String, Object>();
            settings.put("teamId", teamId != null ? teamId : old.get("teamId"));
            settings.put("projectId", projectId != null ? projectId : old.get("projectId"));
            settings.put("image", image != null ? image : old.getOrDefault("image", VercelClient.DEFAULT_IMAGE));
            next.put("vercel", settings);
        }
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
        if (agent37) {
            if (creating || validateOnly || given != null) {
                checkAgent37(key, id);
                next.put("checkedAt", Ids.now());
            }
        } else if (northflank) {
            if (creating
                    || validateOnly
                    || given != null
                    || projectId != null
                    || plans != null
                    || image != null) {
                checkNorthflank(next, key, id);
                next.put("checkedAt", Ids.now());
            }
        } else if (vercel) {
            if (creating
                    || validateOnly
                    || given != null
                    || teamId != null
                    || projectId != null
                    || image != null) {
                checkVercel(next, key, id);
                next.put("checkedAt", Ids.now());
            }
        } else if (nomac) {
            if (creating || validateOnly || given != null) {
                checkNomac(key, id);
                next.put("checkedAt", Ids.now());
            }
        } else if (given != null || validateOnly) {
            checkKey(key, id);
            next.put("checkedAt", Ids.now());
        }
        boolean checkTemplate = kind.equals(E2B)
                && (validateOnly
                        || given != null
                        || size != null
                        || project != null
                        || creating);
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
        String newId = id != null
                ? id
                : vercel || northflank || agent37 || nomac
                        ? kind + "-" + UUID.randomUUID()
                                           .toString()
                                           .replace("-", "")
                                           .substring(0, 12)
                        : "e2b-" + UUID.randomUUID()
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
        for (var row : store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE cloud_json IS NOT NULL ORDER BY added_at, id"))) {
            machines.add(RemoteMachines.machineJson(row));
        }
        out.put("machines", machines);
        out.put("providerKinds", List.of(E2B, NorthflankClient.KIND, Agent37Client.KIND, VercelClient.KIND, NomacClient.KIND));
        var disk = new LinkedHashMap<String, Object>();
        disk.put("minGiB", (long) NorthflankClient.MIN_DISK_GIB);
        disk.put("maxGiB", (long) NorthflankClient.MAX_DISK_GIB);
        disk.put("defaultGiB", (long) NorthflankClient.DEFAULT_DISK_GIB);
        var settings = new LinkedHashMap<String, Object>();
        settings.put(NorthflankClient.KIND, disk);
        var a37Disk = new LinkedHashMap<String, Object>();
        a37Disk.put("minGiB", (long) Agent37Client.MIN_DISK_GIB);
        a37Disk.put("maxGiB", (long) Agent37Client.MAX_DISK_GIB);
        a37Disk.put("defaultGiB", (long) Agent37Client.DEFAULT_DISK_GIB);
        var caps = new LinkedHashMap<String, Object>();
        for (String type : Agent37Client.INSTANCE_TYPES) {
            var bySize = new LinkedHashMap<String, Object>();
            for (String sz : Agent37Client.SIZES) {
                bySize.put(sz, (long) Agent37Client.diskFor(Agent37Client.MAX_DISK_GIB, type, sz));
            }
            caps.put(type, bySize);
        }
        a37Disk.put("sizeMaxGiB", caps);
        settings.put(Agent37Client.KIND, a37Disk);
        out.put("diskSettings", settings);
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
        var raw = store.tx(db -> store.rows(db, "SELECT config_json AS json FROM cloud_machine_provider WHERE id = ?", asked));
        if (!raw.isEmpty() && Json.parse((String) raw.getFirst().get("json")) instanceof Map<?, ?> rm && rm.containsKey("retiredFrom")) {
            // A removed entry's key kept for the reaper names no entry.
            return new LinkedHashMap<>(Map.of("ok", true, "unconfirmedStops", new ArrayList<>()));
        }
        var saved = find(id);
        if (provider != null && saved != null && !provider.equals(saved.getOrDefault("provider", E2B))) {
            throw RpcException.invalidParams("the entry "
                    + id
                    + " is a "
                    + providerName((String) saved.getOrDefault("provider", E2B))
                    + " entry, not "
                    + provider);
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
        if (saved != null) {
            // The entry's sandboxes are stopped and deleted below with its settings.
            removing.put(id, saved);
        }
        store.tx(db -> store.exec(db, "DELETE FROM cloud_machine_provider WHERE id = ?", gone));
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
        if (key != null && client(saved, key, id).sandboxesLeft(store.daemonId(), id)) {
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
        removing.remove(id);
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

    /**
     * The settings of entries whose removal is stopping and deleting their
     * sandboxes.
     */
    private final Map<String, Map<String, Object>> removing = new ConcurrentHashMap<>();

    /**
     * Entry {@code id}'s settings, also while its removal deletes its
     * sandboxes; null when unknown.
     */
    Map<String, Object> settingsFor(String id) {
        var saved = find(id);
        return saved != null ? saved : removing.get(id);
    }
}
