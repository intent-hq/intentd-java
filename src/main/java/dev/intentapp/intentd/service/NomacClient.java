package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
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
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.E2bClient.Listed;
import dev.intentapp.intentd.service.E2bClient.Lost;
import dev.intentapp.intentd.service.E2bClient.Output;
import dev.intentapp.intentd.service.E2bClient.Sandbox;

/**
 * intent-nodes' NoMac adapter: a machine is one named NoMac drive ({@code
 * ~/drive} on a NoMac cloud Mac, kept between sessions); the Mac that holds it
 * is a session, which a pause stops and a resume starts again on the same
 * drive. Only the drive survives a stop, so intentd lives in {@code
 * ~/drive/bin} and its data dir in {@code ~/drive/.intent}. The API key goes
 * only in the Authorization header, never in a URL, body, log or error.
 */
final class NomacClient implements CloudApi {
    static final String KIND = "nomac";
    static final String NAME = "NoMac";
    static final List<String> SIZES = List.of("6x10");
    static final String DEFAULT_SIZE = "6x10";
    static final String DEFAULT_API_URL = "https://nomac.app/api/v1";
    static final String DEFAULT_RELEASE_URL = "https://github.com/intent-hq/intentd/releases/download";
    static final String RELEASE_ASSET = "intentd-aarch64-apple-darwin.tar.xz";
    static final String DRIVE_PREFIX = "intent.";
    static final String ENTRY_PREFIX = "nomac-";
    static final String BACKEND_ID_TAG = "intentBackendId";
    static final String ENTRY_ID_TAG = "intentEntryId";

    private static final int IDLE_SECS = 3600;
    private static final int DEFAULT_TIMEOUT_SECS = 30 * 60;
    private static final long SPEND_CAP_MICRO = 50_000_000L;
    private static final int QUEUE_SECS = 600;
    private static final int MAX_ERROR_MESSAGE = 512;
    private static final long REQUEST_TIMEOUT_SECS = 60;
    private static final long COMMAND_TIMEOUT_SECS = 900;
    private static final long RETRY_WINDOW_MS = 120_000;
    private static final long RETRY_INTERVAL_MS = 1_000;
    private static final long MAX_BACKOFF_MS = 8_000;
    private static final long READY_TIMEOUT_MS = 600_000;
    private static final long POLL_WAIT_SECS = 20;
    private static final long MAX_JOB_SECS = 3600;

    static final String INSTALL_SCRIPT =
            """
            set -eu
            want="intentd $INTENT_VERSION"
            if command -v intentd >/dev/null 2>&1 && [ "$(intentd --version 2>/dev/null)" = "$want" ]; then
              exit 0
            fi
            bin="$HOME/drive/bin"
            mkdir -p "$bin"
            tmp=$(mktemp -d)
            trap 'rm -rf "$tmp"' EXIT
            curl -fsSL --retry 3 "$INTENT_RELEASE_URL" | tar -xJ -C "$tmp"
            src="$tmp/intentd-aarch64-apple-darwin"
            cp "$src/intentd" "$src/libexec/tailcat" "$bin/"
            [ "$("$bin/intentd" --version)" = "$want" ]
            """;

    static final String WRAPPER =
            """
            export PATH="$HOME/drive/bin:$PATH"
            export INTENTD_DATA_DIR="${INTENTD_DATA_DIR:-$HOME/drive/.intent}"
            exec "$0" "$@"
            """;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(Redirect.NORMAL)
            .build();
    private final String key;
    private final String entry;

    NomacClient(String key, String entry) {
        if (key == null || key.isEmpty()) {
            throw CloudMachines.notConfigured(entry);
        }
        this.key = key;
        this.entry = entry;
    }

    static String apiUrl() {
        String v = System.getenv("INTENTD_NOMAC_API_URL");
        return (v == null || v.isBlank()
                ? DEFAULT_API_URL
                : v.strip())
                .replaceAll("/+$", "");
    }

    static String releaseUrl() {
        String v = System.getenv("INTENTD_NOMAC_RELEASE_URL");
        return (v == null || v.isBlank()
                ? DEFAULT_RELEASE_URL
                : v.strip())
                .replaceAll("/+$", "");
    }

    static String releaseAssetUrl(String version) {
        return releaseUrl() + "/v" + version + "/" + RELEASE_ASSET;
    }

    private static boolean hex12(String text) {
        if (text == null || text.length() != 12) {
            return false;
        }
        for (int i = 0; i < 12; i++) {
            char c = text.charAt(i);
            if (!((c >= '0' && c <= '9')
                    || (c >= 'a' && c <= 'f'))) {
                return false;
            }
        }
        return true;
    }

    private static boolean hex8(String text) {
        if (text == null || text.length() != 8) {
            return false;
        }
        for (int i = 0; i < 8; i++) {
            char c = text.charAt(i);
            if (!((c >= '0' && c <= '9')
                    || (c >= 'a' && c <= 'f'))) {
                return false;
            }
        }
        return true;
    }

    static String driveName(String backendId, String entryId, String random) {
        if (backendId == null || entryId == null || !entryId.startsWith(ENTRY_PREFIX)) {
            return null;
        }
        String entryHex = entryId.substring(ENTRY_PREFIX.length());
        if (!hex12(entryHex) || !hex8(random)) {
            return null;
        }
        UUID uuid;
        try {
            uuid = UUID.fromString(backendId);
        } catch (IllegalArgumentException e) {
            return null;
        }
        byte[] bytes = ByteBuffer.allocate(16)
                .putLong(uuid.getMostSignificantBits())
                .putLong(uuid.getLeastSignificantBits())
                .array();
        String encoded = Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(bytes);
        return DRIVE_PREFIX + encoded + "." + entryHex + "." + random;
    }

    static String[] parseDriveName(String name) {
        if (name == null || !name.startsWith(DRIVE_PREFIX)) {
            return null;
        }
        String[] parts = name.substring(DRIVE_PREFIX.length()).split("\\.", -1);
        if (parts.length != 3 || parts[2].length() != 8 || !hex12(parts[1])) {
            return null;
        }
        byte[] bytes;
        try {
            bytes = Base64.getUrlDecoder().decode(parts[0]);
        } catch (IllegalArgumentException e) {
            return null;
        }
        if (bytes.length != 16) {
            return null;
        }
        var buf = ByteBuffer.wrap(bytes);
        var uuid = new UUID(buf.getLong(), buf.getLong());
        return new String[] {uuid.toString(), ENTRY_PREFIX + parts[1]};
    }

    private static boolean ended(String state) {
        return "stopping".equals(state)
                || "stopped".equals(state)
                || "failed".equals(state)
                || "expired".equals(state)
                || "ended".equals(state);
    }

    private static final class Conflict extends RuntimeException {
        final int status;
        final String detail;

        Conflict(int status, String detail) {
            super(detail);
            this.status = status;
            this.detail = detail;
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

    // ---- HTTP --------------------------------------------------------------------------------------

    private String scrub(String text) {
        if (text == null) {
            return "";
        }
        String cleaned = key.isEmpty() ? text : text.replace(key, "<redacted>");
        var out = new StringBuilder(Math.min(cleaned.length(), MAX_ERROR_MESSAGE));
        cleaned.codePoints()
               .limit(MAX_ERROR_MESSAGE)
               .forEach(c -> out.appendCodePoint(Character.isISOControl(c) ? ' ' : c));
        return out.toString();
    }

    private static long parseHeldWait(String path) {
        int idx = path.indexOf("wait=");
        if (idx < 0) {
            return 0;
        }
        String rest = path.substring(idx + 5);
        int amp = rest.indexOf('&');
        if (amp >= 0) {
            rest = rest.substring(0, amp);
        }
        try {
            return Math.max(0, Long.parseLong(rest));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static long backoffMs(int attempt) {
        return Math.min(MAX_BACKOFF_MS, RETRY_INTERVAL_MS << Math.min(attempt, 4));
    }

    private static Long retryAfterSecs(HttpResponse<String> response) {
        if (response.statusCode() != 429) {
            return null;
        }
        return response.headers()
                       .firstValue("retry-after")
                       .map(String::trim)
                       .map(s -> {
                           try {
                               return Long.parseLong(s);
                           } catch (NumberFormatException e) {
                               return null;
                           }
                       })
                       .orElse(null);
    }

    private HttpResponse<String> send(String method, String path, Object body,
            String action, String idempotencyKey, boolean retry) {
        long timeoutSecs = REQUEST_TIMEOUT_SECS + parseHeldWait(path);
        long startedMs = System.currentTimeMillis();
        int attempt = 0;
        while (true) {
            var builder = HttpRequest.newBuilder(URI.create(apiUrl() + path))
                    .timeout(Duration.ofSeconds(timeoutSecs))
                    .header("Authorization", "Bearer " + key);
            if (idempotencyKey != null) {
                builder.header("Idempotency-Key", idempotencyKey);
            }
            if (body != null) {
                builder.header("Content-Type", "application/json").method(method, BodyPublishers.ofString(Json.write(body)));
            } else {
                builder.method(method, BodyPublishers.noBody());
            }
            HttpResponse<String> response;
            try {
                response = http.send(builder.build(), BodyHandlers.ofString());
            } catch (IOException e) {
                long wait = backoffMs(attempt);
                if (retry && System.currentTimeMillis() - startedMs + wait <= RETRY_WINDOW_MS) {
                    attempt++;
                    sleepMs(wait);
                    continue;
                }
                throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: NoMac is unreachable (" + action + "): " + scrub(e.getMessage()),
                        entry, KIND);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: interrupted (" + action + ")", entry,
                        KIND);
            }
            int status = response.statusCode();
            if (status / 100 == 2) {
                return response;
            }
            Long retryAfter = retryAfterSecs(response);
            Long waitMs = retryWaitMs(status, retryAfter, startedMs, attempt);
            if (retry && waitMs != null) {
                attempt++;
                sleepMs(waitMs);
                continue;
            }
            throw refusal(status, response.body(), retryAfter, action);
        }
    }

    private static Long retryWaitMs(int status, Long retryAfterSecs, long startedMs,
            int attempt) {
        long wait;
        if (status >= 500 && status <= 599) {
            wait = backoffMs(attempt);
        } else if (status == 429 && attempt < 3) {
            wait = retryAfterSecs != null ? retryAfterSecs * 1000L : RETRY_INTERVAL_MS;
        } else {
            return null;
        }
        return System.currentTimeMillis() - startedMs + wait <= RETRY_WINDOW_MS ? wait : null;
    }

    private void sleepMs(long ms) {
        try {
            Thread.sleep(Math.max(1, ms));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: interrupted", entry, KIND);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> json(String method, String path, Object body,
            String action, String idempotencyKey, boolean retry) {
        var response = send(method, path, body, action, idempotencyKey, retry);
        try {
            return Json.parse(response.body()) instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
        } catch (RuntimeException e) {
            throw CloudMachines.unavailable("api-error", false, response.statusCode(), "NoMac failed: unexpected " + action + " response",
                    entry, KIND);
        }
    }

    private RuntimeException refusal(int status, String body, Long retryAfterSecs,
            String action) {
        String code = "";
        String message = body == null ? "" : body.strip();
        try {
            if (Json.parse(body) instanceof Map<?, ?> m && m.get("error") instanceof Map<?, ?> e) {
                code = e.get("code") instanceof String c ? c : "";
                message = e.get("message") instanceof String s ? s : "";
            }
        } catch (RuntimeException ignored) {
            // Non-JSON body is kept as the message.
        }
        message = scrub(message);
        String detail = code.isEmpty() ? message : code + ": " + message;
        if (status == 402 || "insufficient_credit".equals(code) || "drive_limit_reached".equals(code)) {
            return quota("plan", retryAfterSecs, "The NoMac account has no credit for this Mac: add credit at NoMac, then try again.");
        }
        if ("session_limit_reached".equals(code)) {
            return quota("concurrency", retryAfterSecs, "NoMac's limit on running Macs for this account is reached: pause another NoMac machine, or raise the limit at NoMac.");
        }
        if ("capacity_unavailable".equals(code)) {
            return CloudMachines.unavailable("no-capacity", true, status, "NoMac has no free Mac right now; nothing was started. Try again later.",
                    entry, KIND);
        }
        if (status == 401) {
            return CloudMachines.keyRejectedBy(KIND, status, entry);
        }
        if (status == 403) {
            return CloudMachines.permissionDenied(KIND, action, status, entry);
        }
        if (status == 404 || status == 410) {
            return new Lost();
        }
        if (status == 409) {
            return new Conflict(status, "NoMac refused " + action + " (HTTP " + status + "): " + detail);
        }
        if (status == 429) {
            return quota("rate", retryAfterSecs, "NoMac's request rate limit is reached: try again shortly.");
        }
        return CloudMachines.unavailable("api-error", status >= 500 && status <= 599, status,
                "NoMac failed: NoMac refused " + action + " (HTTP " + status + "): " + detail, entry, KIND);
    }

    private RpcException quota(String limit, Long retryAfterSecs, String message) {
        var data = new LinkedHashMap<String, Object>();
        data.put("provider", KIND);
        data.put("limit", limit);
        data.put("retryable", !"plan".equals(limit));
        if (retryAfterSecs != null) {
            data.put("retryAfterSeconds", retryAfterSecs);
        }
        if (entry != null && !entry.isEmpty()) {
            data.put("cloudMachineId", entry);
        }
        return RemoteMachines.coded(false, "cloud-quota", message, data);
    }

    private void validateId(String id) {
        boolean ok = id != null
                && !id.isEmpty()
                && id.length() <= 128
                && id.chars().allMatch(c ->
                        c < 128
                                && (Character.isLetterOrDigit(c) || c == '-' || c == '_'));
        if (!ok) {
            throw CloudMachines.unavailable("api-error", false, null, "NoMac failed: NoMac returned a bad id", entry, KIND);
        }
    }

    private void validateName(String name) {
        boolean ok = name != null
                && !name.isEmpty()
                && name.length() <= 64
                && name.charAt(0) < 128
                && Character.isLetterOrDigit(name.charAt(0))
                && name.chars().allMatch(c ->
                        c < 128
                                && (Character.isLetterOrDigit(c)
                                        || c == '.'
                                        || c == '_'
                                        || c == ':'
                                        || c == '@'
                                        || c == '-'));
        if (!ok) {
            throw CloudMachines.unavailable("api-error", false, null, "NoMac failed: bad NoMac drive name", entry, KIND);
        }
    }

    // ---- drives, sessions & jobs -------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private Map<String, Object> drive(String name) {
        validateName(name);
        try {
            var reply = json("GET", "/mac/drives/" + name, null, "read-drive", null,
                    true);
            return reply.get("drive") instanceof Map<?, ?> d ? (Map<String, Object>) d : null;
        } catch (Lost e) {
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> session(String id, long waitSecs) {
        validateId(id);
        String path = waitSecs == 0 ? "/mac/sessions/" + id : "/mac/sessions/" + id + "?wait=" + waitSecs;
        var reply = json("GET", path, null, "read-session", null, true);
        return reply.get("session") instanceof Map<?, ?> s ? (Map<String, Object>) s : Map.of();
    }

    @SuppressWarnings("unchecked")
    private String readySession(String name) {
        var d = drive(name);
        if (d == null) {
            throw new Lost();
        }
        if (d.get("in_use") instanceof Map<?, ?> on && "ready".equals(on.get("state")) && on.get("session_id") instanceof String sid) {
            return sid;
        }
        throw new Lost();
    }

    private Map<String, Object> waitReady(String id) {
        long deadline = System.currentTimeMillis() + READY_TIMEOUT_MS;
        long wait = 0;
        while (true) {
            var s = session(id, wait);
            String state = String.valueOf(s.getOrDefault("state", ""));
            if ("ready".equals(state)) {
                return s;
            }
            if (ended(state)) {
                String why = s.get("failure_code") instanceof String f && !f.isEmpty()
                        ? f
                        : s.get("end_reason") instanceof String r && !r.isEmpty()
                                ? r
                                : state;
                throw CloudMachines.unavailable("api-error", false, null, "NoMac failed: the NoMac Mac " + id + " ended before it was ready: " + why, entry,
                        KIND);
            }
            if (System.currentTimeMillis() >= deadline) {
                throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: the NoMac Mac was not ready after " + (READY_TIMEOUT_MS / 1000) + " s", entry,
                        KIND);
            }
            wait = Math.max(POLL_WAIT_SECS, 1);
        }
    }

    private static boolean jobFinished(Map<String, Object> job) {
        if (job.get("exit_code") != null || job.get("signal") != null) {
            return true;
        }
        String state = String.valueOf(job.getOrDefault("state", ""));
        return "exited".equals(state)
                || "failed".equals(state)
                || "cancelled".equals(state)
                || "canceled".equals(state)
                || "killed".equals(state)
                || "timed_out".equals(state)
                || "lost".equals(state);
    }

    private Output job(String sessionId, String cmd, List<String> args,
                       Map<String, String> envs, Duration timeout) {
        validateId(sessionId);
        long secs = Math.clamp(timeout == null ? COMMAND_TIMEOUT_SECS : timeout.toSeconds(), 1,
                MAX_JOB_SECS);
        var argv = new ArrayList<String>();
        argv.add("/bin/zsh");
        argv.add("-lc");
        argv.add(WRAPPER);
        argv.add(cmd);
        if (args != null) {
            argv.addAll(args);
        }
        var body = new LinkedHashMap<String, Object>();
        body.put("argv", argv);
        body.put("env", envs == null ? Map.of() : envs);
        body.put("timeout_seconds", secs);
        String key = UUID.randomUUID().toString();
        var job = json("POST", "/mac/sessions/" + sessionId + "/jobs?wait=" + POLL_WAIT_SECS,
                body, "run-command", key, true);
        long deadline = System.currentTimeMillis() + (secs + REQUEST_TIMEOUT_SECS) * 1000L;
        while (!jobFinished(job)) {
            if (System.currentTimeMillis() >= deadline) {
                throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: the NoMac command did not end within " + secs + " s", entry,
                        KIND);
            }
            String jobId = String.valueOf(job.getOrDefault("id", ""));
            validateId(jobId);
            job = json("GET", "/mac/sessions/"
                    + sessionId
                    + "/jobs/"
                    + jobId
                    + "?wait="
                    + Math.max(POLL_WAIT_SECS, 1),
                    null, "read-command", null, true);
        }
        int exitCode = job.get("exit_code") instanceof Number n ? n.intValue() : -1;
        String stdout = job.get("stdout") instanceof String s ? s : "";
        String stderr = job.get("stderr") instanceof String s ? s : "";
        return new Output(exitCode, stdout.getBytes(StandardCharsets.UTF_8), stderr.getBytes(StandardCharsets.UTF_8));
    }

    private static Map<String, Object> startBody(String name, int timeoutSecs, boolean reuse) {
        var limits = new LinkedHashMap<String, Object>();
        limits.put("max_duration_seconds", (long) Math.max(timeoutSecs, 60));
        limits.put("idle_timeout_seconds", (long) IDLE_SECS);
        limits.put("spend_cap_microunits", Long.toString(SPEND_CAP_MICRO));
        var body = new LinkedHashMap<String, Object>();
        body.put("access", Map.of("drive", name));
        body.put("limits", limits);
        body.put("queue_seconds", (long) Math.max(QUEUE_SECS, 300));
        if (reuse) {
            body.put("reuse", true);
        }
        return body;
    }

    private void stop(String sessionId) {
        validateId(sessionId);
        try {
            send("DELETE", "/mac/sessions/" + sessionId + "?confirm=true", null, "stop-mac", null,
                    true);
        } catch (Lost ignored) {
            // Already stopped.
        }
    }

    @SuppressWarnings("unchecked")
    private void renew(String sessionId, int timeoutSecs) {
        var out = job(sessionId, "true", List.of(), Map.of(),
                Duration.ofSeconds(60));
        if (!out.success()) {
            throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: the NoMac keep-alive command failed (exit " + out.exitCode() + ")", entry,
                    KIND);
        }
        var current = session(sessionId, 0);
        String state = String.valueOf(current.getOrDefault("state", ""));
        if (ended(state)) {
            throw new Lost();
        }
        if (!(current.get("activity") instanceof Map<?, ?> act) || !(act.get("hard_deadline_at") instanceof Number deadline)) {
            return;
        }
        long wanted = timeoutSecs * 1000L;
        long left = Math.max(0L, deadline.longValue() - System.currentTimeMillis());
        if (left >= wanted) {
            return;
        }
        long minutes = (wanted - left + 59_999L) / 60_000L;
        json("POST", "/mac/sessions/" + sessionId + "/extend", Map.of("minutes", minutes), "extend-mac",
                null, false);
    }

    private void install(String sessionId, String version) {
        Output out;
        try {
            out = job(sessionId, "/bin/sh", List.of("-c", INSTALL_SCRIPT), Map.of("INTENT_VERSION", version, "INTENT_RELEASE_URL", releaseAssetUrl(version)),
                    Duration.ofSeconds(300));
        } catch (Lost e) {
            throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: the NoMac Mac stopped while it started",
                    entry, KIND);
        }
        if (out.success()) {
            return;
        }
        boolean missing = false;
        try {
            missing = !imageReady(version);
        } catch (RuntimeException ignored) {
            // Treat unreadable check as transient download/install failure.
        }
        String stderr = scrub(new String(out.stderr(), StandardCharsets.UTF_8).strip());
        String detail = "intentd "
                + version
                + " could not be installed on the NoMac Mac (exit "
                + out.exitCode()
                + "): "
                + stderr;
        if (missing) {
            throw CloudMachines.unavailable("template-missing", false, null, "intentd for this backend's version has no macOS release to install: " + detail, entry,
                    KIND);
        }
        throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: " + detail, entry,
                KIND);
    }

    // ---- CloudApi ----------------------------------------------------------------------------------

    void checkKey() {
        json("GET", "/me", null, "read-account", null, true);
        json("GET", "/mac/drives", null, "list-drives", null, true);
    }

    boolean imageReady(String version) {
        var request = HttpRequest.newBuilder(URI.create(releaseAssetUrl(version)))
                .timeout(Duration.ofSeconds(REQUEST_TIMEOUT_SECS))
                .method("HEAD", BodyPublishers.noBody())
                .build();
        HttpResponse<Void> response;
        try {
            response = http.send(request, BodyHandlers.discarding());
        } catch (IOException e) {
            throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: NoMac is unreachable: " + scrub(e.getMessage()),
                    entry, KIND);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: interrupted", entry, KIND);
        }
        int status = response.statusCode();
        if (status >= 200 && status <= 399) {
            return true;
        }
        if (status == 404) {
            return false;
        }
        throw CloudMachines.unavailable("api-error", status >= 500, status, "NoMac failed: the intentd release download answered HTTP " + status + " for " + version,
                entry, KIND);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Sandbox create(String image, String size, int timeoutSecs,
                          Map<String, String> tags, String idempotencyKey) {
        String backendId = tags == null ? null : tags.get(BACKEND_ID_TAG);
        String entryId = tags == null ? null : tags.get(ENTRY_ID_TAG);
        String random = UUID.randomUUID()
                            .toString()
                            .replace("-", "")
                            .substring(0, 8);
        String name = driveName(backendId, entryId, random);
        if (name == null) {
            throw CloudMachines.unavailable("api-error", false, null, "NoMac failed: a NoMac machine needs a UUID backend id and a nomac-<12 hex> entry id",
                    entry, KIND);
        }
        int timeout = timeoutSecs > 0 ? timeoutSecs : DEFAULT_TIMEOUT_SECS;
        String key = idempotencyKey != null && !idempotencyKey.isEmpty()
                ? idempotencyKey
                : name;
        Map<String, Object> reply;
        try {
            reply = json("POST", "/mac/sessions", startBody(name, timeout, false), "start-mac", key,
                    true);
        } catch (Conflict c) {
            throw CloudMachines.unavailable("api-error", true, c.status, "NoMac failed: " + c.detail, entry,
                    KIND);
        }
        var sess = reply.get("session") instanceof Map<?, ?> s ? (Map<String, Object>) s : Map.<String, Object>of();
        String sessionId = String.valueOf(sess.getOrDefault("id", ""));
        if (sess.get("drive") instanceof Map<?, ?> d && d.get("name") instanceof String dn && !dn.isEmpty()) {
            name = dn;
        }
        try {
            try {
                waitReady(sessionId);
            } catch (Lost e) {
                throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: the NoMac Mac stopped while it started",
                        entry, KIND);
            }
            install(sessionId, image);
            return new Sandbox(name, null);
        } catch (RuntimeException e) {
            try {
                delete(name);
            } catch (RuntimeException ignored) {
                // Best effort cleanup.
            }
            throw e;
        }
    }

    @Override
    public Output run(Sandbox machine, String cmd, List<String> args,
                      Map<String, String> envs, Duration timeout) {
        String sessionId = readySession(machine.id());
        return job(sessionId, cmd, args, envs, timeout);
    }

    @Override
    @SuppressWarnings("unchecked")
    public boolean pause(String id) {
        var d = drive(id);
        if (d == null) {
            throw new Lost();
        }
        if (d.get("in_use") instanceof Map<?, ?> on && !ended(String.valueOf(on.get("state"))) && on.get("session_id") instanceof String sid) {
            stop(sid);
            return true;
        }
        return false;
    }

    @Override
    @SuppressWarnings("unchecked")
    public boolean connect(String id, int timeoutSecs) {
        var d = drive(id);
        if (d == null) {
            throw new Lost();
        }
        Map<String, Object> inUse = d.get("in_use") instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        boolean running = inUse != null && !ended(String.valueOf(inUse.getOrDefault("state", "")));
        try {
            String sessionId;
            if (running) {
                sessionId = String.valueOf(inUse.getOrDefault("session_id", ""));
            } else {
                var reply = json("POST", "/mac/sessions", startBody(id, timeoutSecs, true), "start-mac",
                        UUID.randomUUID().toString(), true);
                var sess = reply.get("session") instanceof Map<?, ?> s ? (Map<String, Object>) s : Map.of();
                sessionId = String.valueOf(sess.getOrDefault("id", ""));
            }
            waitReady(sessionId);
            renew(sessionId, timeoutSecs);
            return !running;
        } catch (Lost e) {
            throw CloudMachines.unavailable("api-error", true, null, "NoMac failed: the NoMac Mac stopped while it started",
                    entry, KIND);
        } catch (Conflict c) {
            throw CloudMachines.unavailable("api-error", true, c.status, "NoMac failed: " + c.detail, entry,
                    KIND);
        }
    }

    @Override
    public void setTimeout(String id, int timeoutSecs) {
        String sessionId = readySession(id);
        renew(sessionId, timeoutSecs);
    }

    @Override
    @SuppressWarnings("unchecked")
    public boolean delete(String id) {
        long deadline = System.currentTimeMillis() + READY_TIMEOUT_MS;
        while (true) {
            var d = drive(id);
            if (d == null) {
                return false;
            }
            if (d.get("in_use") instanceof Map<?, ?> on) {
                String sid = on.get("session_id") instanceof String s ? s : "";
                if (!ended(String.valueOf(on.get("state"))) && !sid.isEmpty()) {
                    stop(sid);
                }
                if (System.currentTimeMillis() >= deadline) {
                    throw CloudMachines.unavailable("api-error", true, 409, "NoMac failed: the NoMac drive " + id + " is still on a Mac", entry,
                            KIND);
                }
                if (!sid.isEmpty()) {
                    try {
                        session(sid, Math.max(POLL_WAIT_SECS, 1));
                    } catch (RuntimeException ignored) {
                        // Re-check drive state on the next loop.
                    }
                }
                continue;
            }
            try {
                var reply = json("DELETE", "/mac/drives/" + id, null, "delete-drive", null,
                        true);
                return Boolean.TRUE.equals(reply.get("reset"));
            } catch (Lost e) {
                return false;
            } catch (Conflict c) {
                if (System.currentTimeMillis() < deadline) {
                    sleepMs(RETRY_INTERVAL_MS);
                    continue;
                }
                throw CloudMachines.unavailable("api-error", true, c.status, "NoMac failed: " + c.detail, entry,
                        KIND);
            }
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<Listed> list(Map<String, String> tags) {
        var reply = json("GET", "/mac/drives", null, "list-drives", null, true);
        var out = new ArrayList<Listed>();
        if (!(reply.get("drives") instanceof List<?> drives)) {
            return out;
        }
        for (Object item : drives) {
            if (!(item instanceof Map<?, ?> m) || !(m.get("name") instanceof String name)) {
                continue;
            }
            String[] parsed = parseDriveName(name);
            if (parsed == null) {
                continue;
            }
            var metadata = new LinkedHashMap<String, Object>();
            metadata.put(BACKEND_ID_TAG, parsed[0]);
            metadata.put(ENTRY_ID_TAG, parsed[1]);
            boolean mismatch = false;
            if (tags != null) {
                for (var e : tags.entrySet()) {
                    Object have = metadata.get(e.getKey());
                    if (have != null && !have.equals(e.getValue())) {
                        mismatch = true;
                        break;
                    }
                }
            }
            if (mismatch) {
                continue;
            }
            String startedAt = m.get("created_at") instanceof String s ? s : "";
            out.add(new Listed(name, metadata, startedAt));
        }
        return out;
    }
}
