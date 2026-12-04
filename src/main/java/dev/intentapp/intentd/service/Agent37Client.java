package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.E2bClient.Listed;
import dev.intentapp.intentd.service.E2bClient.Lost;
import dev.intentapp.intentd.service.E2bClient.Output;
import dev.intentapp.intentd.service.E2bClient.Sandbox;

/**
 * intent-nodes' Agent37 adapter: a machine is one Agent37 instance started from
 * a workspace template that holds the published Intent node image. A pause is
 * an Agent37 sleep; a wake usually restores memory but can boot fresh from the
 * disk, so the backend starts intentd again when it is not running. Commands
 * run over Agent37's exec API. The key goes only in the Authorization header
 * (REST) and X-Agent37-Key (exec).
 */
final class Agent37Client implements CloudApi {
    static final String KIND = "agent37";
    static final String DEFAULT_API_URL = "https://api.agent37.com/v1";
    static final String DEFAULT_EXEC_URL = "https://sandbox.agent37.app/v1";
    static final String IMAGE_REPOSITORY = "ghcr.io/intent-hq/intent-node";
    static final List<String> SIZES = List.of("2x4", "4x8", "4x16", "4x32");
    static final List<String> INSTANCE_TYPES = List.of("default", "vm");
    static final List<String> REGIONS = List.of("us", "eu", "ap-south");
    static final int BACKSTOP_IDLE_SECS = 30 * 60;
    static final int DEFAULT_DISK_GIB = 20;
    static final int MIN_DISK_GIB = 4;
    static final int MAX_DISK_GIB = 100;

    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration READY_TIMEOUT = Duration.ofSeconds(600);
    private static final Duration EXEC_TIMEOUT = Duration.ofSeconds(900);
    private static final Duration EXEC_GRACE = Duration.ofSeconds(30);
    private static final long RETRY_WINDOW_MS = 120_000;
    private static final long MAX_BACKOFF_MS = 8_000;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();
    private final String key;
    private final String instanceType;
    private final String region;
    private final int diskGiB;
    private final String entry;

    Agent37Client(String key, String instanceType, String region,
                  int diskGiB, String entry) {
        this.key = key;
        this.instanceType = instanceType;
        this.region = region;
        this.diskGiB = diskGiB;
        this.entry = entry;
    }

    static String apiUrl() {
        return NorthflankClient.env("INTENTD_AGENT37_API_URL", DEFAULT_API_URL).replaceAll("/+$", "");
    }

    static String execUrl() {
        return NorthflankClient.env("INTENTD_AGENT37_EXEC_URL", DEFAULT_EXEC_URL).replaceAll("/+$", "");
    }

    /** {@code region_allows}: only {@code us} runs the {@code default} type. */
    static boolean regionAllows(String instanceType, String region) {
        return INSTANCE_TYPES.contains(instanceType)
                && REGIONS.contains(region)
                && (region.equals("us") || instanceType.equals("vm"));
    }

    /** {@code image_ref}: the image of intentd version {@code version}. */
    static String imageRef(String version) {
        return IMAGE_REPOSITORY + ":" + version;
    }

    /**
     * {@code template_name}: {@code intent-node-} and the image's tag, other
     * characters as {@code -}, at most 63.
     */
    static String templateName(String image) {
        int colon = image.lastIndexOf(':');
        String tag = colon < 0 ? image : image.substring(colon + 1);
        var name = new StringBuilder("intent-node-");
        for (char c : tag.toLowerCase(Locale.ROOT).toCharArray()) {
            name.append(
                    c >= 'a' && c <= 'z'
                                    || c >= '0' && c <= '9'
                                    || c == '-'
                            ? c
                            : '-');
        }
        return name.length() > 63 ? name.substring(0, 63) : name.toString();
    }

    /** {@code agent37_max_disk_gib}: the largest disk of {@code size}'s shape. */
    static int maxDisk(String size, boolean vm) {
        if (vm) {
            return 100;
        }
        return switch (size) {
            case "2x4" -> 12;
            case "4x8" -> 20;
            case "4x16" -> 40;
            default -> 80;
        };
    }

    /** {@code disk_for}: the setting, capped at the shape's largest disk. */
    static int diskFor(int disk, String instanceType, String size) {
        return Math.min(disk, maxDisk(size, instanceType.equals("vm")));
    }

    static int memoryGib(String size) {
        return Integer.parseInt(size.substring(size.indexOf('x') + 1));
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

    // ---- requests -----------------------------------------------------------------------------------

    /** A refusal, as either plane sends it. */
    private record Refusal(int status, String code, String message,
                           Long retryAfter) {}

    /**
     * What a call is: the action a 403 names, and whether its 404 means a
     * create's missing image.
     */
    private record Call(String action, boolean slow, boolean create) {}

    private String scrub(String text) {
        String out = text == null ? "" : text.replace(key, "<redacted>");
        var b = new StringBuilder();
        out.codePoints()
           .limit(512)
           .forEach(c -> b.appendCodePoint(Character.isISOControl(c) ? ' ' : c));
        return b.toString();
    }

    /** {@code handling}: "retry", or the error kind and whether it is retryable. */
    private static String[] handling(int status, String code) {
        if (status == 401) {
            return new String[] {"unauthorized", "false"};
        }
        if (status == 402) {
            return new String[] {"plan", "false"};
        }
        if (status == 403) {
            return code.equals("forbidden") ? new String[] {"api", "false"} : new String[] {"permission", "false"};
        }
        if (status == 404) {
            return new String[] {"not-found", "false"};
        }
        if (status == 409 && code.equals("instance_limit_reached")) {
            return new String[] {"concurrency", "true"};
        }
        if ((status == 409 || status == 503)
                && (code.equals("capacity_unavailable") || code.equals("no_capacity"))) {
            return new String[] {"no-capacity", "true"};
        }
        if (status == 409 && code.equals("template_conflict")) {
            return new String[] {"conflict", "false"};
        }
        if ((status == 409 || status == 503 || status == 504)
                        && code.equals("try_again")
                || status == 503 && List.of("wake_failed", "wake_timeout", "host_mesh_not_ready", "instance_saturated").contains(code)
                || status == 502 && List.of("container_unreachable", "upstream_unreachable").contains(code)) {
            return new String[] {"retry", "true"};
        }
        if (status == 409) {
            return new String[] {"conflict", "true"};
        }
        if (status == 429) {
            return new String[] {"rate", "true"};
        }
        return new String[] {"api", Boolean.toString(status >= 500)};
    }

    private static long backoff(int attempt) {
        return Math.min(1000L << Math.min(attempt, 4), MAX_BACKOFF_MS);
    }

    /**
     * How long to wait before sending a refused call again, or -1 when it fails
     * now.
     */
    private static long retryWait(Refusal refusal, long started, int attempt) {
        String kind = handling(refusal.status(), refusal.code())[0];
        long wait;
        if (kind.equals("retry")) {
            wait = backoff(attempt);
        } else if (kind.equals("rate") && attempt < 3) {
            wait = refusal.retryAfter() == null ? 1000 : refusal.retryAfter() * 1000;
        } else {
            return -1;
        }
        return System.currentTimeMillis() - started + wait <= RETRY_WINDOW_MS ? wait : -1;
    }

    private Refusal refusal(HttpResponse<String> response) {
        int status = response.statusCode();
        Long retryAfter = null;
        if (status == 429) {
            try {
                retryAfter = Long.parseLong(response.headers()
                        .firstValue("retry-after")
                        .orElse("")
                        .strip());
            } catch (NumberFormatException ignored) {
                // None.
            }
        }
        String code = "";
        String message = response.body() == null ? "" : response.body().strip();
        try {
            if (Json.parse(response.body()) instanceof Map<?, ?> m) {
                if (m.get("error") instanceof String c) {
                    code = c;
                    message = m.get("message") instanceof String s ? s : c;
                } else if (m.get("error") instanceof Map<?, ?> e) {
                    code = e.get("code") instanceof String c ? c : "";
                    message = e.get("message") instanceof String s ? s : "";
                }
            }
        } catch (RuntimeException ignored) {
            // The raw text.
        }
        return new Refusal(status, code, scrub(message), retryAfter);
    }

    /** The client's {@code error}, then the backend's {@code agent37_error}. */
    private RuntimeException error(Call call, Refusal refusal) {
        int status = refusal.status();
        String detail = refusal.code().isEmpty() ? refusal.message() : refusal.code() + ": " + refusal.message();
        var h = handling(status, refusal.code());
        String kind = h[0];
        boolean retryable = Boolean.parseBoolean(h[1]);
        switch (kind) {
            case "plan", "concurrency", "rate" -> {
                var data = new LinkedHashMap<String, Object>();
                data.put("provider", KIND);
                data.put("limit", kind);
                data.put("retryable", !kind.equals("plan"));
                if (refusal.retryAfter() != null) {
                    data.put("retryAfterSecs", refusal.retryAfter());
                }
                data.put("cloudMachineId", entry);
                String message = switch (kind) {
                    case "plan" -> "The Agent37 wallet cannot pay for this instance: top up the Agent37 wallet, then try again.";
                    case "concurrency" -> "Agent37's limit on awake memory for this workspace is reached: pause another Agent37 machine, or raise the limit at Agent37.";
                    default -> "Agent37's request rate limit is reached: try again shortly.";
                };
                return RemoteMachines.coded(false, "cloud-quota", message, data);
            }
            case "unauthorized" -> {
                return CloudMachines.keyRejectedBy(KIND, status, entry);
            }
            case "permission" -> {
                return CloudMachines.permissionDenied(KIND, call.action(), status, entry);
            }
            case "no-capacity" -> {
                return CloudMachines.unavailable("no-capacity", true, status, "Agent37 has no room for this entry's instance type and size in its region right now; nothing was started elsewhere. Try again later, or pick another size or region in Settings → Nodes.",
                        entry, KIND);
            }
            case "not-found" -> {
                if (call.create()) {
                    return CloudMachines.unavailable("template-missing", false, status, "Agent37 could not start the Intent image for this backend's version; no instance was left behind: Agent37 refused "
                            + call.action()
                            + " (HTTP "
                            + status
                            + "): "
                            + detail,
                            entry, KIND);
                }
                return new Lost();
            }
            default -> {
                return CloudMachines.unavailable(
                        "api-error",
                        retryable || kind.equals("retry"),
                        kind.equals("api") ? status : null,
                        "Agent37 failed: Agent37 refused "
                                + call.action()
                                + " (HTTP "
                                + status
                                + "): "
                                + detail,
                        entry,
                        KIND);
            }
        }
    }

    private RpcException transport(String action) {
        return CloudMachines.unavailable("api-error", true, null, "Agent37 failed: Agent37 is unreachable (" + action + ")", entry,
                KIND);
    }

    private HttpResponse<String> request(Call call, String method, String path,
            Object body) {
        long started = System.currentTimeMillis();
        int attempt = 0;
        while (true) {
            var builder = HttpRequest.newBuilder(URI.create(apiUrl() + path))
                    .timeout(call.slow() ? READY_TIMEOUT : REQUEST_TIMEOUT)
                    .header("Authorization", "Bearer " + key);
            if (body != null) {
                builder.header("Content-Type", "application/json").method(method, BodyPublishers.ofString(Json.write(body)));
            } else {
                builder.method(method, BodyPublishers.noBody());
            }
            HttpResponse<String> response;
            try {
                response = http.send(builder.build(), BodyHandlers.ofString());
            } catch (IOException e) {
                throw transport(call.action());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw transport(call.action());
            }
            if (response.statusCode() / 100 == 2) {
                return response;
            }
            var refusal = refusal(response);
            long wait = retryWait(refusal, started, attempt);
            if (wait >= 0) {
                attempt++;
                sleep(wait);
                continue;
            }
            throw error(call, refusal);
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

    @SuppressWarnings("unchecked")
    private Map<String, Object> json(Call call, String method, String path,
            Object body) {
        var response = request(call, method, path, body);
        try {
            return Json.parse(response.body()) instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
        } catch (RuntimeException e) {
            throw CloudMachines.unavailable("api-error", false, null, "Agent37 failed: unexpected Agent37 " + call.action() + " response", entry,
                    KIND);
        }
    }

    private static boolean validId(String id) {
        return id != null
                && !id.isEmpty()
                && id.length() <= 64
                && id.chars().allMatch(b -> b >= 'a' && b <= 'z'
                        || b >= '0' && b <= '9');
    }

    private Map<String, Object> instance(String id) {
        if (!validId(id)) {
            throw CloudMachines.unavailable("api-error", false, null, "Agent37 failed: bad Agent37 instance id \"" + id + "\"", entry,
                    KIND);
        }
        return json(new Call("read-instance", false, false),
                "GET", "/instances/" + id, null);
    }

    private String failedReason(Map<String, Object> instance) {
        return instance.get("status_reason") instanceof Map<?, ?> r && r.get("message") instanceof String m
                ? m
                : "no reason given";
    }

    // ---- templates ----------------------------------------------------------------------------------

    /**
     * {@code ensure_template}: the template that holds {@code image} exists
     * with that image; its name.
     */
    String ensureTemplate(String image, boolean create) {
        String name = templateName(image);
        String path = "/templates/" + name;
        for (int i = 0; i < 3; i++) {
            try {
                var found = json(new Call("read-template", false, false), "GET", path, null);
                if (image.equals(found.get("image_ref"))) {
                    return String.valueOf(found.get("name"));
                }
                importTemplate("PATCH", path, Map.of("image_ref", image), image, create);
                return name;
            } catch (Lost e) {
                // Not there yet: import it below.
            }
            var body = new LinkedHashMap<String, Object>();
            body.put("name", name);
            body.put("image_ref", image);
            body.put("description", "Intent node, started by an Intent backend");
            try {
                importTemplate("POST", "/templates", body, image, create);
                return name;
            } catch (Conflict c) {
                // Another backend imported it meanwhile: read it again.
            }
        }
        throw CloudMachines.unavailable("api-error", false, null, "Agent37 failed: the Agent37 template " + name + " kept changing while it was imported", entry,
                KIND);
    }

    private static final class Conflict extends RuntimeException {
        Conflict() {
            super("template conflict");
        }
    }

    /** {@code import}: a 400 is an image Agent37 cannot pull (not found). */
    private void importTemplate(String method, String path, Object body,
            String image, boolean create) {
        String action = method.equals("POST") ? "create-template" : "update-template";
        long started = System.currentTimeMillis();
        int attempt = 0;
        while (true) {
            var builder = HttpRequest.newBuilder(URI.create(apiUrl() + path))
                    .timeout(READY_TIMEOUT)
                    .header("Authorization", "Bearer " + key)
                    .header("Content-Type", "application/json")
                    .method(method, BodyPublishers.ofString(Json.write(body)));
            HttpResponse<String> response;
            try {
                response = http.send(builder.build(), BodyHandlers.ofString());
            } catch (IOException e) {
                throw transport(action);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw transport(action);
            }
            if (response.statusCode() / 100 == 2) {
                return;
            }
            var refusal = refusal(response);
            if (refusal.status() == 400) {
                throw new ImageMissing("Agent37 could not import the image "
                        + image
                        + ": Agent37 refused "
                        + action
                        + " (HTTP 400): "
                        + (refusal.code().isEmpty() ? refusal.message() : refusal.code() + ": " + refusal.message()));
            }
            if (refusal.status() == 409 && handling(409, refusal.code())[0].equals("conflict")) {
                throw new Conflict();
            }
            long wait = retryWait(refusal, started, attempt);
            if (wait >= 0) {
                attempt++;
                sleep(wait);
                continue;
            }
            throw error(new Call(action, true, create), refusal);
        }
    }

    /** Agent37 cannot pull the image (its import answered 400). */
    static final class ImageMissing extends RuntimeException {
        ImageMissing(String message) {
            super(message);
        }
    }

    /** {@code image_ready}: the template import works for {@code image}. */
    boolean imageReady(String image) {
        try {
            ensureTemplate(image, false);
            return true;
        } catch (ImageMissing | Lost e) {
            return false;
        }
    }

    /** {@code check_key}: the instance list. */
    void checkKey() {
        json(new Call("list-instances", false, false), "GET", "/instances", null);
    }

    // ---- machines -----------------------------------------------------------------------------------

    @Override
    public Sandbox create(String image, String size, int timeoutSecs,
                          Map<String, String> tags, String idempotencyKey) {
        if (!regionAllows(instanceType, region)) {
            throw CloudMachines.unavailable("api-error", false, null, "Agent37 failed: Agent37 runs no " + instanceType + " instance in region " + region, entry,
                    KIND);
        }
        String template;
        try {
            template = ensureTemplate(image, true);
        } catch (ImageMissing e) {
            throw CloudMachines.unavailable("template-missing", false, 400, "Agent37 could not start the Intent image for this backend's version; no instance was left behind: " + e.getMessage(), entry,
                    KIND);
        }
        var resources = new LinkedHashMap<String, Object>();
        resources.put("cpu", CloudMachines.vcpu(size));
        resources.put("memory", memoryGib(size));
        resources.put("disk", diskFor(diskGiB, instanceType, size));
        var body = new LinkedHashMap<String, Object>();
        body.put("template", template);
        body.put("type", instanceType);
        body.put("region", region);
        body.put("resources", resources);
        body.put("name", "intent-" + UUID.randomUUID()
                .toString()
                .replace("-", "")
                .substring(0, 12));
        body.put("metadata", new TreeMap<>(tags));
        body.put("auto_sleep", true);
        body.put("idle_timeout_seconds", BACKSTOP_IDLE_SECS);
        var created = json(new Call("create-instance", true, true), "POST", "/instances", body);
        String id = String.valueOf(created.get("id"));
        if (!"running".equals(created.get("status"))) {
            try {
                waitRunning(id);
            } catch (RuntimeException e) {
                try {
                    delete(id);
                } catch (RuntimeException ignored) {
                    // The reaper deletes it.
                }
                throw e;
            }
        }
        return new Sandbox(id, null);
    }

    private Map<String, Object> waitRunning(String id) {
        long deadline = System.currentTimeMillis() + READY_TIMEOUT.toMillis();
        while (true) {
            var instance = instance(id);
            String status = String.valueOf(instance.get("status"));
            switch (status) {
                case "running" -> {
                    return instance;
                }
                case "failed" -> throw CloudMachines.unavailable("api-error", false, null, "Agent37 failed: the Agent37 instance failed: " + failedReason(instance), entry,
                        KIND);
                case "deleting", "deleted" -> throw new Lost();
                default -> {}
            }
            if (System.currentTimeMillis() + 1000 > deadline) {
                throw CloudMachines.unavailable("api-error", true, null, "Agent37 failed: the Agent37 instance was not running after 600 s",
                        entry, KIND);
            }
            sleep(1000);
        }
    }

    @Override
    public boolean connect(String id, int timeoutSecs) {
        var instance = instance(id);
        String status = String.valueOf(instance.get("status"));
        switch (status) {
            case "running" -> {
                return false;
            }
            case "sleeping", "stopped" -> {
                var ack = json(new Call("start", true, false), "POST", "/instances/" + id + "/start",
                        Map.of());
                if (!"running".equals(ack.get("status"))) {
                    waitRunning(id);
                }
                return true;
            }
            case "failed" -> throw CloudMachines.unavailable("api-error", false, null, "Agent37 failed: the Agent37 instance failed: " + failedReason(instance), entry,
                    KIND);
            case "deleting", "deleted" -> throw new Lost();
            default -> {
                waitRunning(id);
                return true;
            }
        }
    }

    @Override
    public boolean pause(String id) {
        if (!validId(id)) {
            throw new Lost();
        }
        try {
            request(new Call("sleep", true, false), "POST", "/instances/" + id + "/sleep", null);
            return true;
        } catch (RpcException e) {
            if (e.data() instanceof Map<?, ?> d && Long.valueOf(400).equals(d.get("status"))) {
                var now = instance(id);
                if (List.of("sleeping", "stopped").contains(String.valueOf(now.get("status")))) {
                    return false;
                }
            }
            throw e;
        }
    }

    /**
     * {@code renew}: one exec of {@code true}, which Agent37 counts as
     * activity, so its own auto-sleep does not fire; a sleeping instance is
     * reported lost (the backend marks it paused).
     */
    @Override
    public void setTimeout(String id, int timeoutSecs) {
        var instance = instance(id);
        if (!"running".equals(instance.get("status"))) {
            throw new Lost();
        }
        execLine(id, "true", null, null);
    }

    @Override
    public boolean delete(String id) {
        if (!validId(id)) {
            return false;
        }
        try {
            request(new Call("delete", false, false), "DELETE", "/instances/" + id, null);
            return true;
        } catch (Lost e) {
            return false;
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<Listed> list(Map<String, String> tags) {
        var listed = json(new Call("list-instances", false, false), "GET", "/instances", null);
        var out = new ArrayList<Listed>();
        if (listed.get("data") instanceof List<?> data) {
            for (Object o : data) {
                if (!(o instanceof Map<?, ?> instance)) {
                    continue;
                }
                var metadata = new LinkedHashMap<String, Object>();
                if (instance.get("metadata") instanceof Map<?, ?> m) {
                    m.forEach((k, v) -> {
                        if (v instanceof String s) {
                            metadata.put(String.valueOf(k), s);
                        }
                    });
                }
                if (tags.entrySet()
                        .stream()
                        .allMatch(e -> e.getValue().equals(metadata.get(e.getKey())))) {
                    String started = instance.get("created") instanceof Number n ? Instant.ofEpochSecond(n.longValue()).toString() : "";
                    out.add(new Listed(String.valueOf(instance.get("id")), metadata, started));
                }
            }
        }
        return out;
    }

    // ---- commands -----------------------------------------------------------------------------------

    private static String quote(String text) {
        return "'" + text.replace("'", "'\\''") + "'";
    }

    /**
     * {@code command_line}: the {@code sh -c} line of a command, its
     * environment and its timeout.
     */
    static String commandLine(String cmd, List<String> args, Map<String, String> envs,
            Duration timeout) {
        var line = new StringBuilder();
        for (var e : new TreeMap<>(envs).entrySet()) {
            String name = e.getKey();
            if (name.isEmpty() || Character.isDigit(name.charAt(0)) || !name.chars().allMatch(b -> b < 128 && (Character.isLetterOrDigit(b) || b == '_'))) {
                throw RpcException.invalidParams("bad environment variable name \"" + name + "\"");
            }
            line.append("export ")
                .append(name)
                .append('=')
                .append(quote(e.getValue()))
                .append(" && ");
        }
        line.append("exec ");
        if (timeout != null) {
            line.append("timeout --foreground -k 5 ")
                .append(Math.max(1, timeout.toSeconds()))
                .append(' ');
        }
        line.append(quote(cmd));
        for (String a : args) {
            line.append(' ').append(quote(a));
        }
        return line.toString();
    }

    @Override
    public Output run(Sandbox machine, String cmd, List<String> args,
                      Map<String, String> envs, Duration timeout) {
        return execLine(machine.id(), commandLine(cmd, args, envs, timeout), null, timeout);
    }

    /**
     * {@code exec_line}: one command through {@code POST
     * {exec}/instances/{id}/exec}.
     */
    private Output execLine(String id, String line, String user,
                            Duration timeout) {
        if (!validId(id)) {
            throw new Lost();
        }
        var body = new LinkedHashMap<String, Object>();
        body.put("command", line);
        body.put("name", "intent-" + UUID.randomUUID()
                .toString()
                .replace("-", ""));
        if (user != null) {
            body.put("user", user);
        }
        Duration budget = (timeout == null || timeout.compareTo(EXEC_TIMEOUT) > 0
                ? EXEC_TIMEOUT
                : timeout)
                .plus(EXEC_GRACE);
        long started = System.currentTimeMillis();
        int attempt = 0;
        while (true) {
            var request = HttpRequest.newBuilder(URI.create(execUrl() + "/instances/" + id + "/exec"))
                    .timeout(budget)
                    .header("X-Agent37-Key", key)
                    .header("Content-Type", "application/json")
                    .POST(BodyPublishers.ofString(Json.write(body)))
                    .build();
            HttpResponse<String> response;
            try {
                response = http.send(request, BodyHandlers.ofString(StandardCharsets.UTF_8));
            } catch (IOException e) {
                long next = backoff(attempt);
                if (System.currentTimeMillis() - started + next <= RETRY_WINDOW_MS) {
                    attempt++;
                    sleep(next);
                    continue;
                }
                throw transport("exec");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw transport("exec");
            }
            if (response.statusCode() / 100 == 2) {
                if (!(Json.parse(response.body()) instanceof Map<?, ?> out) || !(out.get("exit_code") instanceof Number code)) {
                    throw CloudMachines.unavailable("api-error", false, null, "Agent37 failed: unexpected Agent37 exec response",
                            entry, KIND);
                }
                return new Output(
                        code.intValue(),
                        String.valueOf(out.get("stdout") == null ? "" : out.get("stdout")).getBytes(StandardCharsets.UTF_8),
                        String.valueOf(out.get("stderr") == null ? "" : out.get("stderr")).getBytes(StandardCharsets.UTF_8));
            }
            var refusal = refusal(response);
            long wait = retryWait(refusal, started, attempt);
            if (wait < 0 && refusal.status() == 400 && waking(id)) {
                long next = backoff(attempt);
                wait = System.currentTimeMillis() - started + next <= RETRY_WINDOW_MS ? next : -1;
            }
            if (wait >= 0) {
                attempt++;
                sleep(wait);
                continue;
            }
            throw error(new Call("exec", false, false), refusal);
        }
    }

    private boolean waking(String id) {
        try {
            return List.of("waking", "starting", "restarting", "updating", "provisioning").contains(String.valueOf(instance(id).get("status")));
        } catch (RuntimeException e) {
            return false;
        }
    }
}
