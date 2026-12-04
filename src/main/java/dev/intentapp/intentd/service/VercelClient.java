package dev.intentapp.intentd.service;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.E2bClient.Listed;
import dev.intentapp.intentd.service.E2bClient.Lost;
import dev.intentapp.intentd.service.E2bClient.Output;
import dev.intentapp.intentd.service.E2bClient.Sandbox;

/**
 * intent-nodes' Vercel Sandbox adapter: a machine is one persistent Vercel
 * sandbox in the entry's project, started from the Intent node image in a
 * Vercel Container Registry repository. A pause is a stop (a disk snapshot); a
 * resume starts a new session from it, without memory or processes. Commands
 * run through Vercel's command API as the image's user. The access token goes
 * only in the Authorization header (and as the registry's basic password);
 * never in a URL, body, log or error.
 */
final class VercelClient implements CloudApi {
    static final String KIND = "vercel";
    static final String NAME = "Vercel";
    static final String DEFAULT_API_URL = "https://api.vercel.com";
    static final String DEFAULT_REGISTRY_URL = "https://vcr.vercel.com";
    static final String DEFAULT_IMAGE = "sutterhill/intent-images/intent-node";
    static final List<String> SIZES = List.of("2x4", "4x8", "8x16");
    static final long SNAPSHOT_EXPIRATION_MS = 31L * 24 * 60 * 60 * 1000;
    static final int MAX_TAGS = 5;
    static final String MANIFEST_ACCEPT = "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, " + "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json";

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();
    private final String token;
    private final String teamId;
    private final String projectId;
    private final String entry;

    VercelClient(String token, String teamId, String projectId,
                 String entry) {
        this.token = token;
        this.teamId = teamId;
        this.projectId = projectId;
        this.entry = entry;
    }

    static String apiUrl() {
        String v = System.getenv("INTENTD_VERCEL_API_URL");
        return (v == null || v.isBlank()
                ? DEFAULT_API_URL
                : v.strip())
                .replaceAll("/+$", "");
    }

    static String registryUrl() {
        String v = System.getenv("INTENTD_VERCEL_REGISTRY_URL");
        return (v == null || v.isBlank()
                ? DEFAULT_REGISTRY_URL
                : v.strip())
                .replaceAll("/+$", "");
    }

    static boolean validTeamId(String id) {
        return prefixed(id, "team_");
    }

    static boolean validProjectId(String id) {
        return prefixed(id, "prj_");
    }

    private static boolean prefixed(String id, String prefix) {
        if (id == null || !id.startsWith(prefix)) {
            return false;
        }
        String rest = id.substring(prefix.length());
        return rest.length() >= 1 && rest.length() <= 64 && rest.chars().allMatch(c -> c < 128 && Character.isLetterOrDigit(c));
    }

    /**
     * A Vercel Container Registry repository without tag: {@code
     * <team>/<project>/<repository>} or {@code <repository>}.
     */
    static boolean validImage(String image) {
        if (image == null || image.length() > 256) {
            return false;
        }
        String[] parts = image.split("/", -1);
        if (parts.length != 1 && parts.length != 3) {
            return false;
        }
        for (String part : parts) {
            if (part.isEmpty() || !part.chars().allMatch(b ->
                    b >= 'a' && b <= 'z'
                            || b >= '0' && b <= '9'
                            || b == '.'
                            || b == '_'
                            || b == '-')) {
                return false;
            }
        }
        return true;
    }

    static int vcpus(String size) {
        return Integer.parseInt(size.substring(0, size.indexOf('x')));
    }

    /**
     * {@code CloudErrorKind::SessionCap}: the session cannot outlive the plan's
     * cap.
     */
    static final class SessionCap extends RuntimeException {
        SessionCap() {
            super("the Vercel session reached the plan's cap");
        }
    }

    @Override
    public String kind() {
        return KIND;
    }

    @Override
    public boolean capsRun() {
        return false;
    }

    @Override
    public boolean keepsMemory() {
        return false;
    }

    // ---- requests ----------------------------------------------------------------------------------

    private String url(String path) {
        return apiUrl()
                + path
                + (path.contains("?") ? "&" : "?")
                + "teamId="
                + teamId;
    }

    private String scrub(String text) {
        return text == null ? "" : text.replace(token, "<redacted>");
    }

    private HttpResponse<String> send(String method, String path, Object body,
            String action, Duration timeout) {
        var request = HttpRequest.newBuilder(URI.create(url(path)))
                .timeout(timeout)
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .method(method, body == null ? BodyPublishers.ofString("") : BodyPublishers.ofString(Json.write(body)))
                .build();
        HttpResponse<String> response;
        try {
            response = http.send(request, BodyHandlers.ofString());
        } catch (IOException e) {
            throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: Vercel could not be reached (" + action + ")", entry,
                    KIND);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: interrupted (" + action + ")", entry,
                    KIND);
        }
        if (response.statusCode() / 100 != 2) {
            throw refusal(response.statusCode(), response.body(), action);
        }
        return response;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> json(String method, String path, Object body,
            String action) {
        var response = send(method, path, body, action,
                Duration.ofSeconds(action.equals("create-sandbox") || action.equals("resume")
                        ? 300
                        : 60));
        try {
            return Json.parse(response.body()) instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
        } catch (RuntimeException e) {
            throw CloudMachines.unavailable("api-error", false, response.statusCode(), "Vercel failed: unexpected " + action + " reply",
                    entry, KIND);
        }
    }

    /**
     * Vercel's refusal, as intent-nodes' {@code handling} classifies it, then
     * {@code vercel_error}.
     */
    private RuntimeException refusal(int status, String body, String action) {
        String code = "";
        String message = body == null ? "" : body.strip();
        boolean invalidToken = false;
        try {
            if (Json.parse(body) instanceof Map<?, ?> m && m.get("error") instanceof Map<?, ?> e) {
                code = e.get("code") instanceof String c ? c : "";
                message = e.get("message") instanceof String s ? s : "";
                invalidToken = Boolean.TRUE.equals(e.get("invalidToken"));
            }
        } catch (RuntimeException ignored) {
            // A body that is not JSON is the message.
        }
        message = scrub(message);
        if (message.length() > 512) {
            message = message.substring(0, 512);
        }
        String detail = code.isEmpty() ? message : code + ": " + message;
        if (status == 401 || status == 403 && invalidToken) {
            return CloudMachines.keyRejectedBy(KIND, status, entry);
        }
        if (status == 403) {
            return CloudMachines.permissionDenied(KIND, action, status, entry);
        }
        if (status == 404 && message.startsWith("Could not find project")) {
            return CloudMachines.projectMissing(KIND, status, entry);
        }
        if (status == 404 || status == 410) {
            if (action.equals("create-sandbox")) {
                return CloudMachines.unavailable("template-missing", false, status, "Vercel could not start the Intent image for this backend's version; no sandbox was left behind: Vercel refused " + action + " (HTTP " + status + "): " + detail,
                        entry, KIND);
            }
            return new Lost();
        }
        if (status == 400 && code.equals("sandbox_timeout_invalid")) {
            return new SessionCap();
        }
        if (status == 400 && code.equals("bad_request") && message.contains("resources.vcpus")) {
            return quota("plan", "The Vercel plan does not allow this sandbox size: pick a smaller size in Settings → Nodes, or change the Vercel plan.");
        }
        if (status == 429) {
            return quota("rate", "Vercel refused for its rate limits (requests, concurrent sandboxes or vCPU allocation for the team): try again shortly, or pause another Vercel machine.");
        }
        return CloudMachines.unavailable("api-error", status >= 500 || status == 409, status,
                "Vercel failed: Vercel refused " + action + " (HTTP " + status + "): " + detail, entry, KIND);
    }

    private RpcException quota(String limit, String message) {
        var data = new LinkedHashMap<String, Object>();
        data.put("provider", KIND);
        data.put("limit", limit);
        data.put("retryable", !limit.equals("plan"));
        data.put("cloudMachineId", entry);
        return RemoteMachines.coded(false, "cloud-quota", message, data);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> sandbox(String name, boolean resume) {
        return json("GET", "/v2/sandboxes/"
                + name
                + "?projectId="
                + projectId
                + (resume ? "&resume=true" : ""),
                null,
                resume ? "resume" : "read-sandbox");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> session(Map<String, Object> reply) {
        return reply.get("session") instanceof Map<?, ?> s ? (Map<String, Object>) s : Map.of();
    }

    private Map<String, Object> waitRunning(String name, boolean resume) {
        long deadline = System.currentTimeMillis() + 300_000;
        boolean stopped = false;
        while (true) {
            var current = sandbox(name, resume && stopped);
            String status = String.valueOf(session(current).get("status"));
            stopped = status.equals("stopped");
            if (status.equals("running")) {
                return current;
            }
            if (status.equals("failed") || status.equals("aborted")) {
                throw CloudMachines.unavailable("api-error", false, null, "Vercel failed: the Vercel sandbox " + name + " " + status, entry,
                        KIND);
            }
            if (System.currentTimeMillis() + 1000 > deadline) {
                throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: the Vercel sandbox was not running after 300 s",
                        entry, KIND);
            }
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: interrupted", entry, KIND);
            }
        }
    }

    // ---- the provider ------------------------------------------------------------------------------

    /** {@code check_key}: one cheap read of the project's sandboxes. */
    void checkKey() {
        json("GET", "/v2/sandboxes?project=" + projectId + "&limit=1", null, "list-sandboxes");
    }

    /**
     * {@code image_ready}: whether the registry has {@code image} (a {@code
     * <team>/<project>/<repo>:<tag>}); an image in the entry's own project, or
     * a registry that does not answer this team, counts as ready (the create is
     * the real check).
     */
    boolean imageReady(String image) {
        int colon = image.lastIndexOf(':');
        if (colon < 0 || !image.substring(0, colon).contains("/")) {
            return true;
        }
        var request = HttpRequest.newBuilder(URI.create(registryUrl()
                        + "/v2/"
                        + image.substring(0, colon)
                        + "/manifests/"
                        + image.substring(colon + 1)))
                .timeout(Duration.ofSeconds(60))
                .header("Authorization", "Basic " + Base64.getEncoder().encodeToString((teamId + ":" + token).getBytes(StandardCharsets.UTF_8)))
                .header("Accept", MANIFEST_ACCEPT)
                .method("HEAD", BodyPublishers.noBody())
                .build();
        try {
            int status = http.send(request, BodyHandlers.discarding()).statusCode();
            if (status / 100 == 2) {
                return true;
            }
            if (status == 404) {
                return false;
            }
            if (status == 401 || status == 403) {
                return true;
            }
            throw CloudMachines.unavailable("api-error", status >= 500, status, "Vercel failed: the Vercel registry answered HTTP " + status + " for " + image,
                    entry, KIND);
        } catch (IOException e) {
            throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: the Vercel registry could not be reached",
                    entry, KIND);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: interrupted", entry, KIND);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public Sandbox create(String image, String size, int timeoutSecs,
                          Map<String, String> tags, String idempotencyKey) {
        if (tags.size() > MAX_TAGS) {
            throw CloudMachines.unavailable("api-error", false, null, "Vercel keeps at most " + MAX_TAGS + " tags on a sandbox", entry,
                    KIND);
        }
        String name = "intent-" + UUID.randomUUID()
                .toString()
                .replace("-", "")
                .substring(0, 12);
        var body = new LinkedHashMap<String, Object>();
        body.put("projectId", projectId);
        body.put("name", name);
        body.put("image", image);
        body.put("persistent", true);
        body.put("resources", Map.of("vcpus", vcpus(size)));
        body.put("timeout", timeoutSecs * 1000L);
        body.put("tags", tags);
        var keep = new LinkedHashMap<String, Object>();
        keep.put("count", 1);
        keep.put("deleteEvicted", true);
        body.put("keepLastSnapshots", keep);
        body.put("snapshotExpiration", SNAPSHOT_EXPIRATION_MS);
        var created = json("POST", "/v3/sandboxes", body, "create-sandbox");
        if (!"running".equals(session(created).get("status"))) {
            try {
                waitRunning(name, false);
            } catch (RuntimeException e) {
                try {
                    delete(name);
                } catch (RuntimeException ignored) {
                    // The reaper deletes it.
                }
                throw e;
            }
        }
        String id = created.get("sandbox") instanceof Map<?, ?> sb && sb.get("name") instanceof String n
                ? n
                : name;
        return new Sandbox(id, null);
    }

    @Override
    public boolean connect(String id, int timeoutSecs) {
        var current = sandbox(id, true);
        boolean resumed = Boolean.TRUE.equals(current.get("resumed"));
        if (!"running".equals(session(current).get("status"))) {
            waitRunning(id, true);
            resumed = true;
        }
        try {
            setTimeout(id, timeoutSecs);
        } catch (SessionCap e) {
            // At the plan's cap the session cannot be extended: the supervisor's renewal plans the stop and resume.
        }
        return resumed;
    }

    @Override
    public boolean pause(String id) {
        var current = sandbox(id, false);
        var session = session(current);
        if ("stopped".equals(session.get("status"))) {
            return false;
        }
        json("POST", "/v2/sandboxes/sessions/" + session.get("id") + "/stop", null, "stop");
        return true;
    }

    @Override
    public void setTimeout(String id, int timeoutSecs) {
        var session = session(sandbox(id, false));
        if (!"running".equals(session.get("status"))) {
            throw new Lost();
        }
        long wanted = timeoutSecs * 1000L;
        long started = session.get("startedAt") instanceof Number n ? n.longValue() : System.currentTimeMillis();
        long timeout = session.get("timeout") instanceof Number n ? n.longValue() : 0;
        long left = Math.max(0, started + timeout - System.currentTimeMillis());
        if (left >= wanted) {
            return;
        }
        long duration = (wanted - left + 59_999) / 60_000 * 60_000;
        var extended = json("POST", "/v2/sandboxes/sessions/" + session.get("id") + "/extend-timeout",
                Map.of("duration", duration), "extend-timeout");
        if (!"running".equals(session(extended).get("status"))) {
            throw new Lost();
        }
    }

    @Override
    public boolean delete(String id) {
        try {
            send("DELETE", "/v2/sandboxes/" + id + "?projectId=" + projectId + "&deleteOrphanSnapshots=true",
                    null, "delete", Duration.ofSeconds(60));
            return true;
        } catch (Lost e) {
            return false;
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<Listed> list(Map<String, String> tags) {
        var out = new ArrayList<Listed>();
        String query = "/v2/sandboxes?project=" + projectId + "&limit=50";
        var first = tags.containsKey("intentBackendId") ? Map.entry("intentBackendId", tags.get("intentBackendId")) : tags.entrySet()
                .stream()
                .findFirst()
                .orElse(null);
        if (first != null) {
            query += "&tags=" + URLEncoder.encode(first.getKey() + ":" + first.getValue(), StandardCharsets.UTF_8);
        }
        String cursor = null;
        for (int page = 0; page < 100; page++) {
            var reply = json("GET", cursor == null ? query : query + "&cursor=" + URLEncoder.encode(cursor, StandardCharsets.UTF_8),
                    null, "list-sandboxes");
            if (reply.get("sandboxes") instanceof List<?> list) {
                for (Object o : list) {
                    if (!(o instanceof Map<?, ?> sb) || !(sb.get("name") instanceof String name)) {
                        continue;
                    }
                    var sbTags = sb.get("tags") instanceof Map<?, ?> t ? (Map<String, Object>) t : Map.<String, Object>of();
                    if (tags.entrySet()
                            .stream()
                            .allMatch(e -> e.getValue().equals(sbTags.get(e.getKey())))) {
                        String startedAt = sb.get("createdAt") instanceof Number n ? Instant.ofEpochMilli(n.longValue()).toString() : null;
                        out.add(new Listed(name, sbTags, startedAt));
                    }
                }
            }
            cursor = reply.get("pagination") instanceof Map<?, ?> pg && pg.get("next") instanceof String n && !n.isEmpty()
                    ? n
                    : null;
            if (cursor == null) {
                return out;
            }
        }
        return out;
    }

    /**
     * {@code command}: run {@code cmd} through Vercel's command API (as the
     * image's user) and read its NDJSON log stream until the command's exit
     * code.
     */
    @Override
    public Output run(Sandbox machine, String cmd, List<String> args,
                      Map<String, String> envs, Duration timeout) {
        var session = session(sandbox(machine.id(), false));
        if (!"running".equals(session.get("status"))) {
            throw new Lost();
        }
        var command = new ArrayList<String>(List.of("--foreground", "-k", "5", Long.toString(Math.max(1, timeout.toSeconds())),
                cmd));
        command.addAll(args);
        var body = new LinkedHashMap<String, Object>();
        body.put("command", "timeout");
        body.put("args", command);
        body.put("env", envs);
        body.put("wait", true);
        body.put("logs", true);
        var request = HttpRequest.newBuilder(URI.create(url("/v2/sandboxes/sessions/" + session.get("id") + "/cmd")))
                .timeout(timeout.plusSeconds(30))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .POST(BodyPublishers.ofString(Json.write(body)))
                .build();
        HttpResponse<InputStream> response;
        try {
            response = http.send(request, BodyHandlers.ofInputStream());
        } catch (IOException e) {
            throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: Vercel could not be reached (run-command)",
                    entry, KIND);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: interrupted", entry, KIND);
        }
        if (response.statusCode() / 100 != 2) {
            String text;
            try (InputStream in = response.body()) {
                text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            } catch (IOException e) {
                text = "";
            }
            throw refusal(response.statusCode(), text, "run-command");
        }
        var stdout = new StringBuilder();
        var stderr = new StringBuilder();
        Integer exit = null;
        try (var reader = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                if (!(Json.parse(line) instanceof Map<?, ?> m)) {
                    continue;
                }
                if (m.get("command") instanceof Map<?, ?> c) {
                    if (c.get("exitCode") instanceof Number n) {
                        exit = n.intValue();
                        break;
                    }
                    continue;
                }
                String text = m.get("data") instanceof String s
                        ? s
                        : m.get("data") == null ? "" : Json.write(m.get("data"));
                switch (String.valueOf(m.get("stream"))) {
                    case "stdout" -> stdout.append(text);
                    case "stderr" -> stderr.append(text);
                    case "error" -> {
                        String msg = m.get("data") instanceof Map<?, ?> d ? d.get("code") + ": " + scrub(String.valueOf(d.get("message"))) : "error";
                        throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: the Vercel command failed: " + msg, entry,
                                KIND);
                    }
                    default -> {}
                }
            }
        } catch (IOException | RuntimeException e) {
            if (e instanceof RpcException r) {
                throw r;
            }
            throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: the Vercel command stream broke off",
                    entry, KIND);
        }
        if (exit == null) {
            throw CloudMachines.unavailable("api-error", true, null, "Vercel failed: the Vercel command stream ended before the command finished",
                    entry, KIND);
        }
        return new Output(exit, stdout.toString().getBytes(StandardCharsets.UTF_8),
                stderr.toString().getBytes(StandardCharsets.UTF_8));
    }
}
