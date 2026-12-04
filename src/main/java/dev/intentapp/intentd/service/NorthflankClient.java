package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.net.http.WebSocket;
import java.net.http.WebSocket.Listener;
import java.net.http.WebSocketHandshakeException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.E2bClient.Listed;
import dev.intentapp.intentd.service.E2bClient.Lost;
import dev.intentapp.intentd.service.E2bClient.Output;
import dev.intentapp.intentd.service.E2bClient.Sandbox;

/**
 * intent-nodes' Northflank adapter: a machine is one deployment service in the
 * entry's project with one volume mounted at {@code /home/user}. A pause scales
 * the service to zero and keeps the volume, so a resume keeps the disk but not
 * the memory. Commands run over Northflank's command execution WebSocket as the
 * image's {@code user}; a new or resumed volume is first handed to that user by
 * a root setup script. The API token goes only in the Authorization header and
 * the first frame of a command stream.
 */
final class NorthflankClient implements CloudApi {
    static final String KIND = "northflank";
    static final String DEFAULT_API_URL = "https://api.northflank.com/v1";
    static final String DEFAULT_EXEC_URL = "wss://api.northflank.com/v1";
    static final String DEFAULT_IMAGE = "ghcr.io/intent-hq/intent-node";
    static final List<String> SIZES = List.of("2x4", "4x8", "8x16");
    static final Map<String, String> DEFAULT_PLANS = Map.of("2x4", "nf-compute-200", "4x8", "nf-compute-400", "8x16", "nf-compute-800-16");
    static final String NODE_TAG = "intent-node";
    static final String HOME = "/home/user";
    static final String RUN_AS = "user";
    static final int DEFAULT_DISK_GIB = 20;
    static final int MIN_DISK_GIB = 6;
    static final int MAX_DISK_GIB = 500;
    static final String TAGS_ENV = "INTENT_TAGS";
    static final int MAX_TAGS_JSON = 16 * 1024;
    static final String VOLUME_PREFIX = "volume:";
    static final int NO_USER_EXIT = 3;
    static final int NO_DROP_EXIT = 4;
    static final String HOME_READY = "intent-home-ready";
    static final int MAX_COLLECTED = 16 * 1024 * 1024;
    static final String STREAM_ENDED = "the command stream ended before the command finished";
    static final String MANIFEST_TYPES = "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, " + "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json";
    static final String DOCKER_HUB = "registry-1.docker.io";

    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(60);
    private static final long READY_TIMEOUT_MS = 600_000;
    private static final long FAST_POLL_WINDOW_MS = 60_000;
    private static final long CRASH_WINDOW_MS = 6_000;
    private static final int CRASH_POLLS = 3;
    private static final int MAX_RATE_RETRIES = 3;
    private static final long MAX_RETRY_WAIT_SECS = 30;
    private static final long EXEC_DRAIN_MS = 30_000;

    /**
     * Services connected or created since their home was handed to {@link
     * #RUN_AS}.
     */
    private final Set<String> homePending = new HashSet<>();

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();
    private final String token;
    private final String projectId;
    private final Map<String, String> plans;
    private final int diskGiB;
    private final String entry;

    NorthflankClient(String token, String projectId, Map<String, String> plans,
                     int diskGiB, String entry) {
        this.token = token;
        this.projectId = projectId;
        this.plans = plans;
        this.diskGiB = diskGiB;
        this.entry = entry;
    }

    static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank()
                ? fallback
                : v.strip();
    }

    static String apiUrl() {
        return env("INTENTD_NORTHFLANK_API_URL", DEFAULT_API_URL).replaceAll("/+$", "");
    }

    static String execUrl() {
        return env("INTENTD_NORTHFLANK_EXEC_URL", DEFAULT_EXEC_URL).replaceAll("/+$", "");
    }

    static String registryUrl() {
        String v = env("INTENTD_NORTHFLANK_REGISTRY_URL", null);
        return v == null ? null : v.replaceAll("/+$", "");
    }

    /** A Northflank id: 3-100 bytes of letters, digits and single hyphens. */
    static boolean validId(String id) {
        return id != null
                && id.length() >= 3
                && id.length() <= 100
                && id.chars().allMatch(b -> b < 128 && (Character.isLetterOrDigit(b) || b == '-'))
                && !id.startsWith("-")
                && !id.endsWith("-")
                && !id.contains("--");
    }

    /** An image repository without tag or digest: {@code [host[:port]/]path}. */
    static boolean validRepository(String image) {
        if (image == null
                || image.isEmpty()
                || image.length() > 256
                || image.contains("@")) {
            return false;
        }
        String[] parts = image.split("/", -1);
        Predicate<String> path = p ->
                !p.isEmpty() && p.chars().allMatch(b ->
                        b >= 'a' && b <= 'z'
                                || b >= '0' && b <= '9'
                                || b == '.'
                                || b == '_'
                                || b == '-');
        Predicate<String> host = p ->
                !p.isEmpty() && p.chars().allMatch(b ->
                        b < 128
                                && (Character.isLetterOrDigit(b)
                                        || b == '.'
                                        || b == '-'
                                        || b == ':'));
        if (parts.length == 1) {
            return path.test(parts[0]);
        }
        String first = parts[0];
        boolean firstOk = first.contains(".") || first.contains(":") || first.equals("localhost")
                ? host.test(first)
                : path.test(first);
        for (int i = 1; i < parts.length; i++) {
            if (!path.test(parts[i])) {
                return false;
            }
        }
        return firstOk;
    }

    /**
     * {@code backend_tag}: {@code intent-backend-} and the first 12 hex digits
     * of the backend id's SHA-256.
     */
    static String backendTag(String backendId) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(backendId.getBytes(StandardCharsets.UTF_8));
            var out = new StringBuilder("intent-backend-");
            for (int i = 0; i < 6; i++) {
                out.append(String.format("%02x", digest[i]));
            }
            return out.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public String kind() {
        return KIND;
    }

    @Override
    public boolean keepsMemory() {
        return false;
    }

    @Override
    public boolean capsRun() {
        return false;
    }

    @Override
    public boolean hasLease() {
        return false;
    }

    // ---- REST ---------------------------------------------------------------------------------------

    private String scrub(String text) {
        String out = text == null ? "" : text.replace(token, "<redacted>");
        return out.length() > 512 ? out.substring(0, 512) : out;
    }

    /**
     * What a call is: the action a 403 names and what a 404 means ({@code
     * lost}, {@code project}, {@code create}).
     */
    private record Call(String action, String notFound) {}

    private static String query(Map<String, String> query) {
        if (query.isEmpty()) {
            return "";
        }
        var b = new StringBuilder("?");
        for (var e : query.entrySet()) {
            if (b.length() > 1) {
                b.append('&');
            }
            b.append(e.getKey())
             .append('=')
             .append(URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8));
        }
        return b.toString();
    }

    private HttpResponse<String> request(Call call, String method, String path,
            Map<String, String> query, Object body) {
        int attempt = 0;
        while (true) {
            var builder = HttpRequest.newBuilder(URI.create(apiUrl() + path + query(query)))
                    .timeout(REQUEST_TIMEOUT)
                    .header("Authorization", "Bearer " + token);
            if (body != null) {
                builder.header("Content-Type", "application/json").method(method, BodyPublishers.ofString(Json.write(body)));
            } else {
                builder.method(method, BodyPublishers.noBody());
            }
            HttpResponse<String> response;
            try {
                response = http.send(builder.build(), BodyHandlers.ofString());
            } catch (IOException e) {
                throw CloudMachines.unavailable("api-error", true, null,
                        "Northflank failed: Northflank is unreachable: " + scrub(String.valueOf(e.getMessage())), entry, KIND);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw CloudMachines.unavailable("api-error", true, null, "Northflank failed: interrupted", entry, KIND);
            }
            int status = response.statusCode();
            if (status / 100 == 2) {
                return response;
            }
            String message = errorMessage(response.body());
            if (status == 429) {
                Long wait = retryAfter(response);
                long secs = wait == null ? 1 : wait;
                if (attempt < MAX_RATE_RETRIES && secs <= MAX_RETRY_WAIT_SECS) {
                    attempt++;
                    sleep(secs * 1000);
                    continue;
                }
                var data = new LinkedHashMap<String, Object>();
                data.put("provider", KIND);
                data.put("limit", "rate");
                data.put("retryable", true);
                if (wait != null) {
                    data.put("retryAfterSecs", wait);
                }
                data.put("cloudMachineId", entry);
                throw RemoteMachines.coded(false, "cloud-quota", "Northflank's request rate limit is reached: try again shortly.", data);
            }
            throw mapError(call, status, message);
        }
    }

    private static Long retryAfter(HttpResponse<?> response) {
        for (String name : List.of("retry-after", "x-ratelimit-reset")) {
            var v = response.headers().firstValue(name);
            if (v.isPresent()) {
                try {
                    return Long.parseLong(v.get().strip());
                } catch (NumberFormatException ignored) {
                    // The next header.
                }
            }
        }
        return null;
    }

    private String errorMessage(String body) {
        String text = body == null ? "" : body.strip();
        try {
            if (Json.parse(body) instanceof Map<?, ?> m) {
                if (m.get("error") instanceof Map<?, ?> e && e.get("message") instanceof String s) {
                    text = s;
                } else if (m.get("message") instanceof String s) {
                    text = s;
                } else if (m.get("data") instanceof Map<?, ?> d && d.get("message") instanceof String s) {
                    text = s;
                }
            }
        } catch (RuntimeException ignored) {
            // A body that is not JSON is the message.
        }
        return scrub(text);
    }

    private static boolean planLimit(String message) {
        String text = message.toLowerCase(Locale.ROOT);
        return text.contains("quota") || text.contains("limit") && List.of("exceed", "reached", "maximum", "insufficient", "plan")
                .stream()
                .anyMatch(text::contains);
    }

    /**
     * intent-nodes' {@code map_error}, then the backend's {@code
     * provider_error} for Northflank.
     */
    private RuntimeException mapError(Call call, int status, String message) {
        if (List.of(400, 402, 403, 409, 422).contains(status) && planLimit(message)) {
            var data = new LinkedHashMap<String, Object>();
            data.put("provider", KIND);
            data.put("limit", "plan");
            data.put("retryable", false);
            data.put("cloudMachineId", entry);
            return RemoteMachines.coded(false, "cloud-quota", "Northflank refused for the project's or account's quota: pick a smaller size in Settings → Nodes, or raise the quota at Northflank.",
                    data);
        }
        if (status == 401) {
            return CloudMachines.keyRejectedBy(KIND, status, entry);
        }
        if (status == 403) {
            return CloudMachines.permissionDenied(KIND, call.action(), status, entry);
        }
        if (status == 404) {
            return switch (call.notFound()) {
                case "project" -> CloudMachines.projectMissing(KIND, status, entry);
                case "create" -> CloudMachines.unavailable("template-missing", false, status, "Northflank could not start the Intent image for this backend's version; no service was left behind: Northflank refused " + call.action() + " (HTTP 404): " + message,
                        entry, KIND);
                default -> new Lost();
            };
        }
        if (status == 409) {
            return new Conflict("Northflank failed: Northflank refused " + call.action() + " (HTTP 409): " + message);
        }
        return CloudMachines.unavailable("api-error", status >= 500, status, "Northflank failed: Northflank refused "
                + call.action()
                + " (HTTP "
                + status
                + "): "
                + message,
                entry, KIND);
    }

    /** A 409: retryable, and a volume still held by a service going away. */
    final class Conflict extends RuntimeException {
        Conflict(String message) {
            super(message);
        }

        RpcException error() {
            return CloudMachines.unavailable("api-error", true, null, getMessage(), entry,
                    KIND);
        }
    }

    @SuppressWarnings("unchecked")
    private Object data(HttpResponse<String> response, String action) {
        try {
            if (Json.parse(response.body()) instanceof Map<?, ?> m) {
                return m.get("data");
            }
        } catch (RuntimeException ignored) {
            // Below.
        }
        throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: unexpected Northflank " + action + " response", entry,
                KIND);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> dataMap(HttpResponse<String> response, String action) {
        return data(response, action) instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    private Map<String, Object> get(Call call, String path) {
        try {
            return dataMap(request(call, "GET", path, Map.of(), null), call.action());
        } catch (Conflict c) {
            throw c.error();
        }
    }

    private Map<String, Object> post(Call call, String path, Object body) {
        try {
            return dataMap(request(call, "POST", path, Map.of(), body), call.action());
        } catch (Conflict c) {
            throw c.error();
        }
    }

    /**
     * Every item of a paginated list; {@code key} names the array inside {@code
     * data}, null when it is the array.
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> listAll(Call call, String path, String key) {
        var found = new ArrayList<Map<String, Object>>();
        String cursor = null;
        for (int page = 0; page < 1000; page++) {
            var q = new LinkedHashMap<String, String>();
            q.put("per_page", "100");
            if (cursor != null) {
                q.put("cursor", cursor);
            }
            HttpResponse<String> response;
            try {
                response = request(call, "GET", path, q, null);
            } catch (Conflict c) {
                throw c.error();
            }
            Map<String, Object> envelope;
            try {
                envelope = Json.parse(response.body()) instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
            } catch (RuntimeException e) {
                throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: unexpected Northflank " + call.action() + " response", entry,
                        KIND);
            }
            Object items = key == null
                    ? envelope.get("data")
                    : envelope.get("data") instanceof Map<?, ?> d ? d.get(key) : null;
            if (items instanceof List<?> list) {
                for (Object o : list) {
                    if (o instanceof Map<?, ?> m) {
                        found.add((Map<String, Object>) m);
                    }
                }
            }
            if (envelope.get("pagination") instanceof Map<?, ?> pg
                    && Boolean.TRUE.equals(pg.get("hasNextPage"))
                    && pg.get("cursor") instanceof String c
                    && !c.isEmpty()) {
                cursor = c;
            } else {
                return found;
            }
        }
        throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the Northflank " + call.action() + " list did not end", entry,
                KIND);
    }

    // ---- entry checks -------------------------------------------------------------------------------

    /** {@code project}: the project's region; 404 is project-missing. */
    String projectRegion() {
        var body = get(new Call("read-project", "project"), "/projects/" + projectId);
        return body.get("deployment") instanceof Map<?, ?> d && d.get("region") instanceof String r
                ? r
                : "";
    }

    /**
     * {@code plans}: Northflank's compute plans as {@code id -> [cpu,
     * memoryMiB]}.
     */
    Map<String, double[]> plans() {
        var body = get(new Call("list-plans", "lost"), "/plans");
        var out = new LinkedHashMap<String, double[]>();
        if (body.get("plans") instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> p && p.get("id") instanceof String id) {
                    double cpu = p.get("cpuResource") instanceof Number n ? n.doubleValue() : 0;
                    double ram = p.get("ramResource") instanceof Number n ? n.doubleValue() : 0;
                    out.put(id, new double[] {cpu, Math.round(Math.max(0, ram))});
                }
            }
        }
        return out;
    }

    /**
     * {@code check_services}: whether the token may list the project's services
     * (the reaper does).
     */
    void checkServices() {
        try {
            request(new Call("list-services", "lost"), "GET", "/projects/" + projectId + "/services",
                    Map.of("per_page", "1"), null);
        } catch (Conflict c) {
            throw c.error();
        }
    }

    // ---- machines -----------------------------------------------------------------------------------

    private void ensureTags(List<String> wanted) {
        var existing = new HashSet<String>();
        for (var t : listAll(new Call("list-tags", "lost"), "/tags", "tags")) {
            existing.add(String.valueOf(t.get("name")));
        }
        for (String tag : wanted) {
            if (!existing.contains(tag)) {
                post(new Call("create-tag", "lost"), "/tags", Map.of("name", tag));
            }
        }
    }

    private Map<String, Object> service(String id) {
        return get(new Call("read-service", "lost"), "/projects/" + projectId + "/services/" + id);
    }

    /** The parts of a service this adapter reads. */
    private record View(boolean paused, String status, String image,
                        String createdAt, Map<String, Object> tags) {
        @SuppressWarnings("unchecked")
        static View of(Map<String, Object> v) {
            var deployment = v.get("deployment") instanceof Map<?, ?> d ? (Map<String, Object>) d : Map.<String, Object>of();
            Object instances = deployment.get("instances");
            boolean paused = Boolean.TRUE.equals(v.get("servicePaused")) || instances instanceof Number n && n.longValue() == 0;
            String status = v.get("status") instanceof Map<?, ?> s && s.get("deployment") instanceof Map<?, ?> sd && sd.get("status") instanceof String st
                    ? st
                    : "";
            String image = deployment.get("external") instanceof Map<?, ?> e && e.get("imagePath") instanceof String i
                    ? i
                    : "";
            String created = v.get("createdAt") instanceof String c ? c : "";
            Map<String, Object> tags = null;
            if (v.get("runtimeEnvironment") instanceof Map<?, ?> env && env.get(TAGS_ENV) instanceof String t) {
                try {
                    if (Json.parse(t) instanceof Map<?, ?> m) {
                        tags = (Map<String, Object>) m;
                    }
                } catch (RuntimeException ignored) {
                    // No tags.
                }
            }
            return new View(paused, status, image, created, tags);
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted");
        }
    }

    /**
     * {@code wait_ready}: until the deployment is COMPLETED with a running
     * container.
     */
    private View waitReady(String id) {
        long started = System.currentTimeMillis();
        long deadline = started + READY_TIMEOUT_MS;
        int crashPolls = 0;
        long crashSince = 0;
        while (true) {
            var view = View.of(service(id));
            if (view.status().equals("FAILED")) {
                throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the Northflank deployment failed: the image \"" + view.image() + "\" could not be pulled or started", entry,
                        KIND);
            }
            if (view.status().equals("COMPLETED") && !view.paused()) {
                var found = get(new Call("read-service", "lost"), "/projects/" + projectId + "/services/" + id + "/containers");
                var statuses = new ArrayList<String>();
                if (found.get("containers") instanceof List<?> list) {
                    for (Object o : list) {
                        statuses.add(o instanceof Map<?, ?> c ? String.valueOf(c.get("status")) : "");
                    }
                }
                if (statuses.contains("TASK_RUNNING")) {
                    return view;
                }
                boolean exited = !statuses.isEmpty() && statuses.stream().allMatch(s -> List.of("TASK_FAILED", "TASK_KILLED", "TASK_FINISHED").contains(s));
                if (exited) {
                    if (crashPolls == 0) {
                        crashSince = System.currentTimeMillis();
                    }
                    crashPolls++;
                } else {
                    crashPolls = 0;
                }
                if (crashPolls >= CRASH_POLLS && System.currentTimeMillis() - crashSince >= CRASH_WINDOW_MS) {
                    throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the Northflank container keeps exiting before it runs",
                            entry, KIND);
                }
            }
            long interval = System.currentTimeMillis() - started < FAST_POLL_WINDOW_MS ? 1000 : 5000;
            if (System.currentTimeMillis() + interval > deadline) {
                throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the Northflank service was not ready after 600 s",
                        entry, KIND);
            }
            sleep(interval);
        }
    }

    @Override
    public Sandbox create(String image, String size, int timeoutSecs,
                          Map<String, String> tags, String idempotencyKey) {
        String plan = plans.getOrDefault(size, DEFAULT_PLANS.get(size));
        if (plan == null || plan.isEmpty()) {
            throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: a Northflank machine needs a deployment plan",
                    entry, KIND);
        }
        String backend = tags.get("intentBackendId");
        String tagsJson = Json.write(new TreeMap<>(tags));
        if (tagsJson.length() > MAX_TAGS_JSON) {
            throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the tags take " + tagsJson.length() + " bytes; a Northflank machine holds at most " + MAX_TAGS_JSON, entry,
                    KIND);
        }
        var teamTags = List.of(NODE_TAG, backendTag(backend));
        ensureTags(teamTags);
        String name = "intent-" + UUID.randomUUID()
                .toString()
                .replace("-", "")
                .substring(0, 12);
        var volumeBody = new LinkedHashMap<String, Object>();
        volumeBody.put("name", name);
        volumeBody.put("tags", teamTags);
        volumeBody.put("mounts", List.of(Map.of("containerMountPath", HOME)));
        var spec = new LinkedHashMap<String, Object>();
        spec.put("accessMode", "ReadWriteOnce");
        spec.put("storageSize", (long) Math.max(diskGiB, MIN_DISK_GIB) * 1024);
        volumeBody.put("spec", spec);
        var volume = post(new Call("create-volume", "create"), "/projects/" + projectId + "/volumes", volumeBody);
        String volumeId = String.valueOf(volume.get("id"));
        var serviceBody = new LinkedHashMap<String, Object>();
        serviceBody.put("name", name);
        serviceBody.put("description", "Intent cloud machine");
        serviceBody.put("tags", teamTags);
        serviceBody.put("billing", Map.of("deploymentPlan", plan));
        var deployment = new LinkedHashMap<String, Object>();
        deployment.put("instances", 1);
        deployment.put("external", Map.of("imagePath", image));
        serviceBody.put("deployment", deployment);
        serviceBody.put("runtimeEnvironment", Map.of(TAGS_ENV, tagsJson));
        serviceBody.put("ports", List.of());
        serviceBody.put("createOptions", Map.of("volumesToAttach", List.of(volumeId)));
        Map<String, Object> service;
        try {
            service = post(new Call("create-service", "create"), "/projects/" + projectId + "/services/deployment", serviceBody);
        } catch (RuntimeException e) {
            try {
                deleteVolume(volumeId);
            } catch (RuntimeException ignored) {
                // The reaper deletes it.
            }
            throw e;
        }
        String id = String.valueOf(service.get("id"));
        try {
            waitReady(id);
        } catch (RuntimeException e) {
            try {
                deleteMachine(id, volumeId);
            } catch (RuntimeException ignored) {
                // The reaper deletes it.
            }
            throw e;
        }
        synchronized (homePending) {
            homePending.add(id);
        }
        return new Sandbox(id, null);
    }

    @Override
    public boolean connect(String id, int timeoutSecs) {
        var view = View.of(service(id));
        boolean resumed = view.paused();
        if (resumed) {
            post(new Call("resume", "lost"), "/projects/" + projectId + "/services/" + id + "/resume",
                    Map.of("instances", 1));
        }
        waitReady(id);
        synchronized (homePending) {
            homePending.add(id);
        }
        return resumed;
    }

    @Override
    public boolean pause(String id) {
        post(new Call("pause", "lost"), "/projects/" + projectId + "/services/" + id + "/pause",
                Map.of());
        return true;
    }

    /** A Northflank service has no timeout: nothing to renew. */
    @Override
    public void setTimeout(String id, int timeoutSecs) {}

    private boolean deleteVolume(String id) {
        try {
            request(new Call("delete-volume", "lost"), "DELETE", "/projects/" + projectId + "/volumes/" + id,
                    Map.of(), null);
            return true;
        } catch (Lost e) {
            return false;
        }
    }

    private boolean deleteMachine(String id, String volume) {
        boolean service;
        try {
            request(new Call("delete-service", "lost"), "DELETE", "/projects/" + projectId + "/services/" + id,
                    Map.of("delete_child_objects", "true"), null);
            service = true;
        } catch (Lost e) {
            service = false;
        } catch (Conflict c) {
            throw c.error();
        }
        boolean deleted;
        try {
            deleted = deleteVolume(volume == null ? id : volume);
        } catch (Conflict c) {
            if (!service) {
                throw c.error();
            }
            // The service goes in the background and holds its volume: the reaper deletes it as an orphan.
            deleted = false;
        }
        return service || deleted;
    }

    @Override
    public boolean delete(String id) {
        if (id.startsWith(VOLUME_PREFIX)) {
            try {
                return deleteVolume(id.substring(VOLUME_PREFIX.length()));
            } catch (Conflict c) {
                throw c.error();
            }
        }
        return deleteMachine(id, null);
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<Listed> list(Map<String, String> tags) {
        String backend = tags.get("intentBackendId");
        if (backend == null || backend.isEmpty()) {
            throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: a Northflank list needs the intentBackendId tag",
                    entry, KIND);
        }
        String tag = backendTag(backend);
        var services = listAll(new Call("list-services", "lost"), "/projects/" + projectId + "/services", "services");
        var found = new ArrayList<Listed>();
        var all = new HashSet<String>();
        for (var s : services) {
            all.add(String.valueOf(s.get("id")));
        }
        for (var listed : services) {
            if (!(listed.get("tags") instanceof List<?> t) || !t.contains(tag)) {
                continue;
            }
            String id = String.valueOf(listed.get("id"));
            Map<String, Object> value;
            try {
                value = service(id);
            } catch (Lost e) {
                continue;
            }
            var view = View.of(value);
            Map<String, Object> machineTags = view.tags() != null ? view.tags() : Map.of("intentBackendId", backend);
            if (tags.entrySet()
                    .stream()
                    .allMatch(e -> e.getValue().equals(machineTags.get(e.getKey())))) {
                found.add(new Listed(id, machineTags, view.createdAt()));
            }
        }
        // A volume whose service is gone is listed as a paused machine so the reaper deletes it.
        if (tags.size() == 1) {
            for (var volume : listAll(new Call("list-volumes", "lost"), "/projects/" + projectId + "/volumes", null)) {
                boolean orphan = !(volume.get("attachedObjects") instanceof List<?> attached) || attached.stream().noneMatch(a ->
                        a instanceof Map<?, ?> m && all.contains(String.valueOf(m.get("id"))));
                if (volume.get("tags") instanceof List<?> t && t.contains(tag) && orphan) {
                    found.add(
                            new Listed(VOLUME_PREFIX + volume.get("id"), Map.of("intentBackendId", backend),
                                    volume.get("createdAt") instanceof String c ? c : ""));
                }
            }
        }
        return found;
    }

    // ---- the image registry -------------------------------------------------------------------------

    /**
     * {@code ImageRef::parse}: registry, repository and reference of {@code
     * image}, or null when malformed.
     */
    static String[] parseImage(String image) {
        String name;
        String reference;
        int at = image.indexOf('@');
        if (at >= 0) {
            name = image.substring(0, at);
            reference = image.substring(at + 1);
        } else {
            int slash = image.lastIndexOf('/') + 1;
            int colon = image.substring(slash).lastIndexOf(':');
            if (colon < 0) {
                return null;
            }
            name = image.substring(0, slash + colon);
            reference = image.substring(slash + colon + 1);
        }
        if (reference.isEmpty() || reference.length() > 128 || !reference.chars().allMatch(b -> b < 128 && (Character.isLetterOrDigit(b) || "_.-:".indexOf(b) >= 0))) {
            return null;
        }
        String registry;
        String path;
        int first = name.indexOf('/');
        String head = first < 0 ? null : name.substring(0, first);
        if (head != null
                && (head.contains(".") || head.contains(":") || head.equals("localhost"))) {
            registry = head;
            path = name.substring(first + 1);
        } else {
            registry = DOCKER_HUB;
            path = name;
        }
        if (registry.equals("docker.io") || registry.equals("index.docker.io")) {
            registry = DOCKER_HUB;
        }
        if (!validRepository(path) || path.contains(":")) {
            return null;
        }
        if (registry.equals(DOCKER_HUB) && !path.contains("/")) {
            path = "library/" + path;
        }
        return new String[] {registry, path, reference};
    }

    /**
     * {@code image_exists}: a HEAD of the manifest, with an anonymous token
     * when the registry asks for one.
     */
    boolean imageExists(String image) {
        var ref = parseImage(image);
        if (ref == null) {
            throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: bad image reference \"" + image + "\"", entry,
                    KIND);
        }
        String host = ref[0].split(":")[0];
        String base = registryUrl() != null ? registryUrl() : (host.equals("localhost") || host.equals("127.0.0.1")
                        ? "http://"
                        : "https://")
                + ref[0];
        String url = base + "/v2/" + ref[1] + "/manifests/" + ref[2];
        String bearer = null;
        for (int i = 0; i < 2; i++) {
            var builder = HttpRequest.newBuilder(URI.create(url))
                    .timeout(REQUEST_TIMEOUT)
                    .header("Accept", MANIFEST_TYPES)
                    .method("HEAD", BodyPublishers.noBody());
            if (bearer != null) {
                builder.header("Authorization", "Bearer " + bearer);
            }
            HttpResponse<Void> response;
            try {
                response = http.send(builder.build(), BodyHandlers.discarding());
            } catch (IOException e) {
                throw CloudMachines.unavailable("api-error", true, null, "Northflank failed: the image registry is unreachable",
                        entry, KIND);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw CloudMachines.unavailable("api-error", true, null, "Northflank failed: interrupted", entry, KIND);
            }
            int status = response.statusCode();
            if (status / 100 == 2) {
                return true;
            }
            if (status == 404
                    || status == 403
                    || status == 401 && bearer != null) {
                return false;
            }
            if (status == 401) {
                var challenge = parseChallenge(response.headers()
                        .firstValue("www-authenticate")
                        .orElse(""));
                if (challenge == null) {
                    return false;
                }
                bearer = anonymousToken(challenge);
                continue;
            }
            throw CloudMachines.unavailable("api-error", status >= 500, status, "Northflank failed: the image registry " + ref[0] + " answered HTTP " + status,
                    entry, KIND);
        }
        return false;
    }

    private String anonymousToken(Map<String, String> challenge) {
        String realm = challenge.get("realm");
        if (registryUrl() != null) {
            String rest = realm.contains("://") ? realm.substring(realm.indexOf("://") + 3) : realm;
            realm = registryUrl()
                    + (rest.indexOf('/') >= 0 ? rest.substring(rest.indexOf('/')) : "");
        }
        var q = new LinkedHashMap<String, String>();
        if (challenge.get("service") != null) {
            q.put("service", challenge.get("service"));
        }
        if (challenge.get("scope") != null) {
            q.put("scope", challenge.get("scope"));
        }
        try {
            var response = http.send(HttpRequest.newBuilder(URI.create(realm + query(q)))
                    .timeout(REQUEST_TIMEOUT)
                    .GET()
                    .build(),
                    BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                throw CloudMachines.unavailable("api-error", false, response.statusCode(), "Northflank failed: the image registry refused an anonymous token (HTTP " + response.statusCode() + ")",
                        entry, KIND);
            }
            if (Json.parse(response.body()) instanceof Map<?, ?> m) {
                Object t = m.get("token") instanceof String s && !s.isEmpty()
                        ? s
                        : m.get("access_token");
                if (t instanceof String s && !s.isEmpty()) {
                    return s;
                }
            }
            throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the image registry sent no anonymous token",
                    entry, KIND);
        } catch (IOException e) {
            throw CloudMachines.unavailable("api-error", true, null, "Northflank failed: the image registry is unreachable",
                    entry, KIND);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "Northflank failed: interrupted", entry, KIND);
        }
    }

    /**
     * {@code parse_challenge}: a Bearer challenge's realm (http or https),
     * service and scope.
     */
    static Map<String, String> parseChallenge(String header) {
        String h = header.strip();
        String rest = h.startsWith("Bearer ")
                ? h.substring(7)
                : h.startsWith("bearer ") ? h.substring(7) : null;
        if (rest == null) {
            return null;
        }
        var out = new LinkedHashMap<String, String>();
        int i = 0;
        while (i < rest.length()) {
            while (i < rest.length() && (rest.charAt(i) == ',' || Character.isWhitespace(rest.charAt(i)))) {
                i++;
            }
            int eq = rest.indexOf('=', i);
            if (eq < 0) {
                break;
            }
            String key = rest.substring(i, eq).strip();
            i = eq + 1;
            var value = new StringBuilder();
            if (i < rest.length() && rest.charAt(i) == '"') {
                i++;
                while (i < rest.length()) {
                    char c = rest.charAt(i++);
                    if (c == '"') {
                        break;
                    }
                    if (c == '\\' && i < rest.length()) {
                        value.append(rest.charAt(i++));
                    } else {
                        value.append(c);
                    }
                }
            } else {
                int comma = rest.indexOf(',', i);
                int end = comma < 0 ? rest.length() : comma;
                value.append(rest, i, end);
                i = end;
            }
            if (List.of("realm", "service", "scope").contains(key)) {
                out.put(key, value.toString());
            }
        }
        String realm = out.get("realm");
        if (realm == null || !(realm.startsWith("https://") || realm.startsWith("http://"))) {
            return null;
        }
        return out;
    }

    // ---- commands -----------------------------------------------------------------------------------

    private static List<String> argv(String cmd, List<String> args, Map<String, String> envs) {
        var argv = new ArrayList<String>();
        argv.add("env");
        if (!envs.containsKey("HOME")) {
            argv.add("HOME=" + HOME);
        }
        for (var e : new TreeMap<>(envs).entrySet()) {
            argv.add(e.getKey() + "=" + e.getValue());
        }
        argv.add(cmd);
        argv.addAll(args);
        return argv;
    }

    /**
     * {@code setup_then_run_script}: as root, hand {@code $HOME} to the user,
     * then run the command as it.
     */
    static String setupScript(String user) {
        return "set -eu\n"
                + "if ! u=$(id -u '"
                + user
                + "' 2>/dev/null) || ! g=$(id -g '"
                + user
                + "' 2>/dev/null); then\n"
                + "  echo \"the image has no account named "
                + user
                + "\" >&2\n"
                + "  exit "
                + NO_USER_EXIT
                + "\n"
                + "fi\n"
                + "if [ \"$(stat -c %u:%g \"$HOME\")\" != \"$u:$g\" ]; then\n"
                + "  chown -R \"$u:$g\" \"$HOME\"\n"
                + "fi\n"
                + "command -v setpriv >/dev/null 2>&1 || exit "
                + NO_DROP_EXIT
                + "\n"
                + "echo "
                + HOME_READY
                + " >&2\n"
                + "exec setpriv --reuid=\"$u\" --regid=\"$g\" --init-groups -- \"$@\"\n";
    }

    @Override
    public Output run(Sandbox machine, String cmd, List<String> args,
                      Map<String, String> envs, Duration timeout) {
        var secrets = new ArrayList<String>();
        secrets.add(token);
        secrets.addAll(envs.values());
        boolean pending;
        synchronized (homePending) {
            pending = homePending.contains(machine.id());
        }
        if (pending) {
            var command = new ArrayList<String>(List.of("env", "HOME=" + HOME, "/bin/sh", "-c",
                    setupScript(RUN_AS), "intent-setup"));
            command.addAll(argv(cmd, args, envs));
            var output = exec(machine.id(), "root", command, timeout, secrets);
            String marker = HOME_READY + "\n";
            String stderr = new String(output.stderr(), StandardCharsets.UTF_8);
            int at = stderr.indexOf(marker);
            if (at >= 0) {
                synchronized (homePending) {
                    homePending.remove(machine.id());
                }
                return new Output(output.exitCode(), output.stdout(),
                        stderr.substring(at + marker.length()).getBytes(StandardCharsets.UTF_8));
            }
            if (output.exitCode() != NO_DROP_EXIT) {
                if (output.exitCode() == NO_USER_EXIT) {
                    throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: this Northflank machine's image predates the unprivileged \"user\" account: remove the machine and start a new one",
                            entry, KIND);
                }
                throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the Northflank machine's home folder could not be handed to \"user\" (exit " + output.exitCode() + "): " + scrubAll(stderr.strip(), secrets),
                        entry, KIND);
            }
            synchronized (homePending) {
                homePending.remove(machine.id());
            }
        }
        return exec(machine.id(), RUN_AS, argv(cmd, args, envs), timeout,
                secrets);
    }

    private static String scrubAll(String text, List<String> secrets) {
        String out = text;
        for (String s : secrets) {
            if (s != null && !s.isEmpty()) {
                out = out.replace(s, "<redacted>");
            }
        }
        return out.length() > 512 ? out.substring(0, 512) : out;
    }

    /**
     * One command over the command execution WebSocket: the init frame, then
     * output until {@code completion}.
     */
    private Output exec(String serviceId, String user, List<String> command,
                        Duration timeout, List<String> secrets) {
        String url = execUrl() + "/command-exec/projects/" + projectId + "/services/" + serviceId;
        var frames = new LinkedBlockingQueue<Object>();
        var listener = new Listener() {
            private final StringBuilder part = new StringBuilder();

            @Override
            public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
                part.append(data);
                if (last) {
                    frames.add(part.toString());
                    part.setLength(0);
                }
                ws.request(1);
                return null;
            }

            @Override
            public CompletionStage<?> onBinary(WebSocket ws, ByteBuffer data, boolean last) {
                byte[] b = new byte[data.remaining()];
                data.get(b);
                part.append(new String(b, StandardCharsets.UTF_8));
                if (last) {
                    frames.add(part.toString());
                    part.setLength(0);
                }
                ws.request(1);
                return null;
            }

            @Override
            public CompletionStage<?> onClose(WebSocket ws, int status, String reason) {
                frames.add(Boolean.FALSE);
                return null;
            }

            @Override
            public void onError(WebSocket ws, Throwable error) {
                frames.add(error);
            }
        };
        WebSocket ws;
        try {
            ws = http.newWebSocketBuilder()
                     .connectTimeout(REQUEST_TIMEOUT)
                     .buildAsync(URI.create(url), listener)
                     .get(REQUEST_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof WebSocketHandshakeException h) {
                throw upgradeRefused(h.getResponse().statusCode(),
                        String.valueOf(h.getResponse().body()));
            }
            throw CloudMachines.unavailable("api-error", true, null, "Northflank failed: Northflank command execution is unreachable",
                    entry, KIND);
        } catch (TimeoutException e) {
            throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the Northflank command stream did not open in time",
                    entry, KIND);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "Northflank failed: interrupted", entry, KIND);
        }
        try {
            var context = new LinkedHashMap<String, Object>();
            context.put("command", command);
            context.put("shell", "none");
            context.put("user", user);
            context.put("tty", false);
            var data = new LinkedHashMap<String, Object>();
            data.put("auth", Map.of("type", "apiToken", "apiToken", token));
            data.put("context", context);
            ws.sendText(Json.write(Map.of("type", "init", "data", data)), true).get(REQUEST_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            var stdout = new StringBuilder();
            var stderr = new StringBuilder();
            Map<?, ?> completion = null;
            long deadline = System.currentTimeMillis()
                    + (timeout == null ? 3_600_000 : timeout.toMillis());
            long drain = 0;
            while (true) {
                long until = drain > 0 ? drain : deadline;
                long wait = until - System.currentTimeMillis();
                Object next = wait <= 0 ? null : frames.poll(wait, TimeUnit.MILLISECONDS);
                if (next == null) {
                    if (drain > 0) {
                        break;
                    }
                    throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the Northflank command timed out after " + timeout.toMillis() + " ms", entry,
                            KIND);
                }
                if (next instanceof Boolean) {
                    break;
                }
                if (next instanceof Throwable) {
                    if (completion != null) {
                        break;
                    }
                    throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: " + STREAM_ENDED, entry,
                            KIND);
                }
                Object frame;
                try {
                    frame = Json.parse((String) next);
                } catch (RuntimeException e) {
                    throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: Northflank sent a malformed command frame",
                            entry, KIND);
                }
                if (!(frame instanceof Map<?, ?> f)) {
                    continue;
                }
                Object d = f.get("data");
                String type = String.valueOf(f.get("type"));
                if (type.equals("init") && !(d instanceof Map<?, ?> dm && "successful".equals(dm.get("auth")))) {
                    throw initRefused(d instanceof Map<?, ?> dm && dm.get("message") instanceof String m
                            ? m
                            : "Reason unknown",
                            secrets);
                }
                if (type.equals("stdOut") || type.equals("stdErr")) {
                    var into = type.equals("stdErr") ? stderr : stdout;
                    if (into.length() < MAX_COLLECTED) {
                        into.append(d instanceof String s ? s : "");
                    }
                    if (drain > 0) {
                        drain = System.currentTimeMillis() + EXEC_DRAIN_MS;
                    }
                } else if (type.equals("completion") && completion == null) {
                    drain = System.currentTimeMillis() + EXEC_DRAIN_MS;
                    completion = d instanceof Map<?, ?> dm ? dm : Map.of();
                } else if (type.equals("error") && completion == null) {
                    String message = d instanceof Map<?, ?> dm && dm.get("message") instanceof String m
                            ? m
                            : d instanceof String s ? s : "unknown error";
                    throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: the Northflank command failed: " + scrubAll(message, secrets), entry,
                            KIND);
                }
            }
            if (completion == null) {
                throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: " + STREAM_ENDED, entry,
                        KIND);
            }
            int exit = completion.get("exitCode") instanceof Number n ? n.intValue() : -1;
            return new Output(exit, stdout.toString().getBytes(StandardCharsets.UTF_8),
                    stderr.toString().getBytes(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "Northflank failed: interrupted", entry, KIND);
        } catch (ExecutionException | TimeoutException e) {
            throw CloudMachines.unavailable("api-error", false, null, "Northflank failed: " + STREAM_ENDED, entry,
                    KIND);
        } finally {
            try {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "").orTimeout(5, TimeUnit.SECONDS);
            } catch (RuntimeException ignored) {
                // Closed already.
            }
            ws.abort();
        }
    }

    private RuntimeException initRefused(String message, List<String> secrets) {
        String m = scrubAll(message, secrets);
        String lower = m.toLowerCase(Locale.ROOT);
        if (lower.contains("could not find service")) {
            return new Lost();
        }
        if (List.of("permission", "forbidden", "not allowed", "not permitted", "access denied")
                .stream()
                .anyMatch(lower::contains)) {
            return CloudMachines.permissionDenied(KIND, "exec", null, entry);
        }
        return CloudMachines.keyRejectedBy(KIND, null, entry);
    }

    private Map<String, Object> rateData() {
        var data = new LinkedHashMap<String, Object>();
        data.put("provider", KIND);
        data.put("limit", "rate");
        data.put("retryable", true);
        data.put("cloudMachineId", entry);
        return data;
    }

    private RuntimeException upgradeRefused(int status, String body) {
        String message = errorMessage(body);
        return switch (status) {
            case 401 -> CloudMachines.keyRejectedBy(KIND, status, entry);
            case 403 -> CloudMachines.permissionDenied(KIND, "exec", status, entry);
            case 404 -> new Lost();
            case 429 -> RemoteMachines.coded(false, "cloud-quota", "Northflank's request rate limit is reached: try again shortly.",
                    rateData());
            default -> CloudMachines.unavailable("api-error", status >= 500 || status == 409, status,
                    "Northflank failed: Northflank refused the command stream (HTTP " + status + "): " + message, entry, KIND);
        };
    }
}
