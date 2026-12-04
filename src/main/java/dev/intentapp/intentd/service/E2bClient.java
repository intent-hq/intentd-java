package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * intent-nodes' E2B client, the calls a sandbox start makes: {@code POST
 * /v2/sandboxes}, {@code DELETE /sandboxes/<id>} and envd's {@code
 * process.Process/Start} over the Connect protocol with JSON frames. The API
 * key, the envd token and process output are never logged; errors carry
 * neither.
 */
final class E2bClient {
    static final String DEFAULT_ENVD_URL = "https://sandbox.e2b.app";
    static final int ENVD_PORT = 49983;
    private static final int MAX_FRAME = 16 * 1024 * 1024;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();
    private final String key;
    private final String entry;

    E2bClient(String key, String entry) {
        this.key = key;
        this.entry = entry;
    }

    static String envdUrl() {
        String v = System.getenv("INTENTD_E2B_ENVD_URL");
        return (v == null || v.isBlank()
                ? DEFAULT_ENVD_URL
                : v.strip())
                .replaceAll("/+$", "");
    }

    /** A created sandbox: its id and envd token (a secret). */
    record Sandbox(String id, String envdToken) {
        @Override
        public String toString() {
            return "Sandbox[" + id + "]";
        }
    }

    /**
     * One finished process: stdout and stderr may carry secrets (a mint prints
     * a token).
     */
    record Output(int exitCode, byte[] stdout, byte[] stderr) {
        boolean success() {
            return exitCode == 0;
        }

        @Override
        public String toString() {
            return "Output[exit " + exitCode + "]";
        }
    }

    private String scrub(String text) {
        return text == null ? "" : text.replace(key, "<redacted>");
    }

    /** {@code create}: a sandbox of {@code template} that pauses on its timeout. */
    Sandbox create(String template, int timeoutSecs, Map<String, String> metadata,
                   String idempotencyKey) {
        var body = new LinkedHashMap<String, Object>();
        body.put("templateID", template);
        body.put("timeout", timeoutSecs);
        body.put("autoPause", true);
        if (!metadata.isEmpty()) {
            body.put("metadata", metadata);
        }
        var request = HttpRequest.newBuilder(URI.create(CloudMachines.apiUrl() + "/v2/sandboxes"))
                .timeout(Duration.ofSeconds(120))
                .header("X-API-Key", key)
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", idempotencyKey)
                .POST(BodyPublishers.ofString(Json.write(body)))
                .build();
        HttpResponse<String> response = send(request, "create");
        int status = response.statusCode();
        if (status / 100 != 2) {
            throw createError(status, response.body());
        }
        if (!(Json.parse(response.body()) instanceof Map<?, ?> m) || !(m.get("sandboxID") instanceof String id) || id.isEmpty()) {
            throw CloudMachines.unavailable("api-error", true, status, "E2B failed: the create reply has no sandbox id", entry);
        }
        return new Sandbox(id, m.get("envdAccessToken") instanceof String t ? t : null);
    }

    private HttpResponse<String> send(HttpRequest request, String what) {
        try {
            return http.send(request, BodyHandlers.ofString());
        } catch (IOException e) {
            throw CloudMachines.unavailable("api-error", true, null, "E2B could not be reached (" + what + "): " + e.getClass().getSimpleName(), entry);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "E2B could not be reached (" + what + ")", entry);
        }
    }

    /** {@code to_error} for a create (Phase::Create). */
    private RpcException createError(int status, String body) {
        String message = "";
        String code = "";
        if (parseQuiet(body) instanceof Map<?, ?> m) {
            message = m.get("message") instanceof String s ? scrub(s) : "";
            code = m.get("error_code") instanceof String s ? scrub(s) : "";
        }
        String lower = (code + " " + message).toLowerCase(Locale.ROOT);
        if (status == 429
                && ((lower.contains("concurren") && lower.contains("sandbox"))
                        || lower.contains("concurrent sandboxes")
                        || lower.contains("concurrent e2b sandboxes"))) {
            return quota("concurrency", "E2B's limit on running sandboxes for this project is reached: stop or pause another sandbox, or raise the plan's limit.");
        }
        if (status == 429) {
            return quota("rate", "E2B's request rate limit is reached: try again shortly.");
        }
        boolean resource = List.of("cpu", "memory", "ram", "too large", "sandbox size")
                .stream()
                .anyMatch(lower::contains);
        boolean limit = List.of("limit", "exceed", "maximum", "plan", "not allowed", "too large")
                .stream()
                .anyMatch(lower::contains);
        if ((status == 400 || status == 403 || status == 422)
                && resource
                && limit) {
            return quota("plan", "E2B refused this sandbox size for the project's plan or limits: pick a smaller size in Settings → Nodes, or use E2B Pro and ask E2B support to raise the project's limits.");
        }
        if (status == 403) {
            return CloudMachines.unavailable("template-missing", false, 403, "E2B does not let this project use the Intent template for this backend's version and size; no sandbox was left behind.",
                    entry);
        }
        if (status == 401) {
            return CloudMachines.keyRejected(status, entry);
        }
        if (status == 404) {
            return CloudMachines.unavailable("template-missing", false, 404, "E2B has no template for this backend's Intent version and size; no sandbox was left behind.", entry);
        }
        return CloudMachines.unavailable("api-error", status >= 502 && status <= 504, status,
                "E2B failed: HTTP "
                        + status
                        + (message.isEmpty() ? "" : ": " + message),
                entry);
    }

    private RpcException quota(String limit, String message) {
        var data = new LinkedHashMap<String, Object>();
        data.put("provider", CloudMachines.E2B);
        data.put("limit", limit);
        data.put("retryable", !limit.equals("plan"));
        data.put("cloudMachineId", entry);
        return RemoteMachines.coded(false, "cloud-quota", message, data);
    }

    /** E2B no longer has the sandbox. */
    static final class Lost extends RuntimeException {
        Lost() {
            super("sandbox not found");
        }
    }

    /**
     * {@code connect}: resume a paused sandbox (true) or keep a running one;
     * {@link Lost} when it is gone.
     */
    boolean connect(String sandboxId, int timeoutSecs) {
        var request = HttpRequest.newBuilder(URI.create(CloudMachines.apiUrl() + "/v2/sandboxes/" + sandboxId + "/connect"))
                .timeout(Duration.ofSeconds(120))
                .header("X-API-Key", key)
                .header("Content-Type", "application/json")
                .POST(BodyPublishers.ofString(Json.write(Map.of("timeout", timeoutSecs))))
                .build();
        var response = send(request, "connect");
        int status = response.statusCode();
        if (status == 404) {
            throw new Lost();
        }
        if (status == 401 || status == 403) {
            throw CloudMachines.keyRejected(status, entry);
        }
        if (status / 100 != 2) {
            throw CloudMachines.unavailable(
                    "api-error",
                    status >= 500 || status == 409 || status == 429,
                    status,
                    "E2B failed to resume the sandbox: HTTP " + status,
                    entry);
        }
        return status == 201;
    }

    /**
     * {@code pause}: keep the sandbox's memory. The POST states {@code
     * Content-Length: 0} (E2B answers 411 without it). Returns false on a
     * conflict (already paused); {@link Lost} when it is gone.
     */
    boolean pause(String sandboxId) {
        var request = HttpRequest.newBuilder(URI.create(CloudMachines.apiUrl() + "/sandboxes/" + sandboxId + "/pause"))
                .timeout(Duration.ofSeconds(120))
                .header("X-API-Key", key)
                .POST(BodyPublishers.noBody())
                .build();
        var response = send(request, "pause");
        int status = response.statusCode();
        if (status == 404) {
            throw new Lost();
        }
        if (status == 409) {
            return false;
        }
        if (status == 401 || status == 403) {
            throw CloudMachines.keyRejected(status, entry);
        }
        if (status / 100 != 2) {
            throw CloudMachines.unavailable("api-error", status >= 500 || status == 429, status,
                    "E2B refused the pause: HTTP " + status, entry);
        }
        return true;
    }

    /**
     * {@code set_timeout}: the sandbox expires {@code timeoutSecs} from now;
     * {@link Lost} on 404.
     */
    void setTimeout(String sandboxId, int timeoutSecs) {
        var request = HttpRequest.newBuilder(URI.create(CloudMachines.apiUrl() + "/sandboxes/" + sandboxId + "/timeout"))
                .timeout(Duration.ofSeconds(60))
                .header("X-API-Key", key)
                .header("Content-Type", "application/json")
                .POST(BodyPublishers.ofString(Json.write(Map.of("timeout", timeoutSecs))))
                .build();
        var response = send(request, "timeout");
        if (response.statusCode() == 404) {
            throw new Lost();
        }
        if (response.statusCode() / 100 != 2) {
            throw CloudMachines.unavailable("api-error", true, response.statusCode(), "E2B refused the timeout renewal: HTTP " + response.statusCode(),
                    entry);
        }
    }

    /** One listed sandbox: its id, metadata and start time. */
    record Listed(String id, Map<String, Object> metadata, String startedAt) {}

    private static String pct(String text) {
        var out = new StringBuilder();
        for (byte b : text.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xff;
            if (Character.isLetterOrDigit(c) && c < 128
                    || c == '-'
                    || c == '.'
                    || c == '_'
                    || c == '~') {
                out.append((char) c);
            } else {
                out.append(String.format("%%%02X", c));
            }
        }
        return out.toString();
    }

    /**
     * {@code list}: the running and paused sandboxes whose metadata has every
     * pair, following every page ({@code x-next-token}).
     */
    @SuppressWarnings("unchecked")
    List<Listed> list(Map<String, String> metadata) {
        var inner = new StringBuilder();
        for (var e : new TreeMap<>(metadata).entrySet()) {
            if (!inner.isEmpty()) {
                inner.append('&');
            }
            inner.append(pct(e.getKey()))
                 .append('=')
                 .append(pct(e.getValue()));
        }
        String query = "metadata=" + pct(inner.toString()) + "&state=" + pct("running,paused");
        var found = new ArrayList<Listed>();
        String next = null;
        for (int page = 0; page < 100; page++) {
            String url = CloudMachines.apiUrl()
                    + "/v2/sandboxes?"
                    + query
                    + (next == null ? "" : "&nextToken=" + pct(next));
            var request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(60))
                    .header("X-API-Key", key)
                    .GET()
                    .build();
            var response = send(request, "list");
            if (response.statusCode() == 401 || response.statusCode() == 403) {
                throw CloudMachines.keyRejected(response.statusCode(), entry);
            }
            if (response.statusCode() / 100 != 2 || !(parseQuiet(response.body()) instanceof List<?> rows)) {
                throw CloudMachines.unavailable("api-error", true, response.statusCode(), "E2B failed to list the sandboxes: HTTP " + response.statusCode(),
                        entry);
            }
            for (Object o : rows) {
                if (o instanceof Map<?, ?> m && m.get("sandboxID") instanceof String id) {
                    found.add(
                            new Listed(
                                    id,
                                    m.get("metadata") instanceof Map<?, ?> md ? (Map<String, Object>) md : Map.of(),
                                    m.get("startedAt") instanceof String at ? at : null));
                }
            }
            next = response.headers()
                           .firstValue("x-next-token")
                           .filter(t -> !t.isEmpty())
                           .orElse(null);
            if (next == null) {
                return found;
            }
        }
        throw CloudMachines.unavailable("api-error", true, null, "E2B failed: the sandbox list did not end", entry);
    }

    /**
     * {@code entry_sandboxes_left}: whether E2B still lists a sandbox of this
     * backend started with entry {@code id} (one without an entry tag counts
     * for {@code "e2b"}); true when E2B cannot answer.
     */
    boolean sandboxesLeft(String backendId, String id) {
        try {
            return list(Map.of("intentBackendId", backendId))
                    .stream()
                    .anyMatch(sb -> sb.metadata().get("intentEntryId") instanceof String e ? e.equals(id) : id.equals(CloudMachines.LEGACY_ENTRY));
        } catch (RpcException e) {
            return true;
        }
    }

    /** {@code delete}: false when the sandbox was already gone. */
    boolean delete(String sandboxId) {
        var request = HttpRequest.newBuilder(URI.create(CloudMachines.apiUrl() + "/sandboxes/" + sandboxId))
                .timeout(Duration.ofSeconds(60))
                .header("X-API-Key", key)
                .DELETE()
                .build();
        var response = send(request, "delete");
        if (response.statusCode() == 404) {
            return false;
        }
        if (response.statusCode() / 100 != 2) {
            throw CloudMachines.unavailable("api-error", true, response.statusCode(), "E2B failed to delete the sandbox: HTTP " + response.statusCode(),
                    entry);
        }
        return true;
    }

    /**
     * {@code run_process}: start {@code cmd} in the sandbox through envd and
     * collect its output.
     */
    Output run(Sandbox sandbox, String cmd, List<String> args,
               Map<String, String> envs, Duration timeout) {
        var process = new LinkedHashMap<String, Object>();
        process.put("cmd", cmd);
        process.put("args", args);
        if (!envs.isEmpty()) {
            process.put("envs", envs);
        }
        var start = new LinkedHashMap<String, Object>();
        start.put("process", process);
        start.put("stdin", false);
        byte[] payload = Json.write(start).getBytes(StandardCharsets.UTF_8);
        var frame = ByteBuffer.allocate(5 + payload.length);
        frame.put((byte) 0)
             .putInt(payload.length)
             .put(payload);
        var builder = HttpRequest.newBuilder(URI.create(envdUrl() + "/process.Process/Start"))
                .timeout(timeout.plusSeconds(10))
                .header("Content-Type", "application/connect+json")
                .header("Connect-Protocol-Version", "1")
                .header("E2b-Sandbox-Id", sandbox.id())
                .header("E2b-Sandbox-Port", Integer.toString(ENVD_PORT))
                .header("Connect-Timeout-Ms", Long.toString(timeout.toMillis()))
                .POST(BodyPublishers.ofByteArray(frame.array()));
        if (sandbox.envdToken() != null) {
            builder.header("X-Access-Token", sandbox.envdToken());
        }
        HttpResponse<InputStream> response;
        try {
            response = http.send(builder.build(), BodyHandlers.ofInputStream());
        } catch (IOException e) {
            throw CloudMachines.unavailable("api-error", true, null, "E2B could not be reached (process): " + e.getClass().getSimpleName(), entry);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "E2B could not be reached (process)", entry);
        }
        if (response.statusCode() != 200) {
            throw CloudMachines.unavailable("api-error", true, response.statusCode(), "E2B failed: envd answered HTTP " + response.statusCode() + " to a stream request",
                    entry);
        }
        var stdout = new ByteArrayOutputStream();
        var stderr = new ByteArrayOutputStream();
        Integer exit = null;
        try (InputStream in = response.body()) {
            while (true) {
                byte[] head = in.readNBytes(5);
                if (head.length < 5) {
                    throw protocol("the process stream closed before it ended");
                }
                int flags = head[0] & 0xff;
                int len = ByteBuffer.wrap(head, 1, 4).getInt();
                if (len < 0 || len > MAX_FRAME) {
                    throw protocol("frame of " + len + " bytes is too large");
                }
                byte[] body = in.readNBytes(len);
                if ((flags & 0x01) != 0) {
                    throw protocol("compressed frames are not supported");
                }
                Object msg = parseQuiet(new String(body, StandardCharsets.UTF_8));
                if ((flags & 0x02) != 0) {
                    if (msg instanceof Map<?, ?> end && end.get("error") instanceof Map<?, ?> err) {
                        throw CloudMachines.unavailable("api-error", true, null,
                                "E2B failed: envd: " + scrub(String.valueOf(err.get("code"))) + ": " + scrub(String.valueOf(err.get("message"))), entry);
                    }
                    break;
                }
                if (!(msg instanceof Map<?, ?> m) || !(m.get("event") instanceof Map<?, ?> event)) {
                    continue;
                }
                if (event.get("data") instanceof Map<?, ?> data) {
                    Object out = data.get("stdout") != null ? data.get("stdout") : data.get("pty");
                    if (out instanceof String b) {
                        stdout.write(Base64.getDecoder().decode(b));
                    } else if (data.get("stderr") instanceof String b) {
                        stderr.write(Base64.getDecoder().decode(b));
                    }
                } else if (event.get("end") instanceof Map<?, ?> end) {
                    exit = end.get("exitCode") instanceof Number n ? n.intValue() : 0;
                }
            }
        } catch (IOException | IllegalArgumentException e) {
            throw CloudMachines.unavailable("api-error", true, null, "E2B failed: the process stream broke: " + e.getClass().getSimpleName(), entry);
        }
        if (exit == null) {
            throw protocol("the process stream ended without an end event");
        }
        return new Output(exit, stdout.toByteArray(), stderr.toByteArray());
    }

    private static Object parseQuiet(String text) {
        try {
            return Json.parse(text);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private RpcException protocol(String message) {
        return CloudMachines.unavailable("api-error", true, null, "E2B failed: " + message, entry);
    }
}
