package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.Exit;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * Daemon-owned guided provider CLI auth flow ({@code providers.authFlow.*},
 * PROTOCOL §5.62, intentd #4138).
 */
public final class ClaudeAuthFlow {
    public static final String EVENT_CHANGED = "providers:auth-flow-changed";
    private static final Duration DEFAULT_TIMEOUT = Duration.ofMinutes(10);
    private static final Duration CALLBACK_TIMEOUT = Duration.ofSeconds(10);
    private static final int MAX_DIAGNOSTIC_CHARS = 512;
    private static final Set<String> ALLOWED_HOSTS = Set.of("claude.ai", "claude.com", "platform.claude.com", "console.anthropic.com");
    private static final Pattern URL_RE = Pattern.compile("https://[^\\s\"'<>]+");
    private static final Pattern OAUTH_URL_RE = Pattern.compile("https://[^\\s\"'<>]*/oauth/[^\\s\"'<>]*");
    private static final Pattern SETUP_TOKEN_RE = Pattern.compile("(?:^|[^A-Za-z0-9_-])(sk-ant-oat\\d*-[A-Za-z0-9_-]{16,})");
    private static final Pattern ANY_SECRET_RE = Pattern.compile("sk-ant-[A-Za-z0-9_-]+");
    private static final Pattern BEARER_RE = Pattern.compile("(?i)\\bBearer\\s+\\S+");
    private static final Pattern QUERY_SECRET_RE = Pattern.compile("(?i)\\b(code|state|token|access_token|refresh_token)=[^&\\s]+");
    private static final Pattern ANSI_RE = Pattern.compile("\\u001B(?:\\[[0-9;?]*[ -/]*[@-~]|\\][^\\u0007\\u001B]*(?:\\u0007|\\u001B\\\\)|[@-Z\\\\-_])");

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(CALLBACK_TIMEOUT)
            .followRedirects(Redirect.NEVER)
            .build();

    private final EventBus events;
    private final ProviderService providers;
    private final PtyHost pty = new PtyHost();
    private final AtomicLong seq = new AtomicLong(1);
    private final Object lock = new Object();
    private ActiveFlow current;

    public ClaudeAuthFlow(EventBus events, ProviderService providers) {
        this.events = events;
        this.providers = providers;
    }

    public void register(Router router) {
        router.register("providers.authFlow.start",
                (p, c) -> {
                    requireHuman();
                    return start(p);
                });
        router.register("providers.authFlow.status",
                (p, c) -> {
                    requireHuman();
                    return status(p);
                });
        router.register("providers.authFlow.submitCode",
                (p, c) -> {
                    requireHuman();
                    return submitCode(p);
                });
        router.register("providers.authFlow.deliverCallback",
                (p, c) -> {
                    requireHuman();
                    return deliverCallback(p);
                });
        router.register("providers.authFlow.cancel",
                (p, c) -> {
                    requireHuman();
                    return cancel(p);
                });
    }

    private static void requireHuman() {
        if (CallerAgent.id() != null) {
            throw RpcException.forbidden("providers.authFlow.* is not available to agents");
        }
    }

    public void shutdown() {
        ActiveFlow f;
        synchronized (lock) {
            f = current;
            if (f != null && !f.isTerminal()) {
                f.phase = "cancelled";
                f.finishedAt = Ids.now();
            }
        }
        if (f != null) {
            f.cleanup(pty);
        }
    }

    private Map<String, Object> start(Params p) {
        if (DaemonMode.orchestrator()) {
            throw RpcException.invalidParams("invalid params: providers.authFlow is only available on regular daemons");
        }
        Map<String, Object> raw = p.raw();
        String providerId = reqStr(raw, "providerId");
        if (!"claude-code".equals(providerId)) {
            throw RpcException.invalidParams("invalid params: unsupported authFlow providerId " + providerId);
        }
        String mode = reqStr(raw, "mode");
        if (!"authLogin".equals(mode) && !"setupToken".equals(mode)) {
            throw RpcException.invalidParams("invalid params: unsupported auth flow mode \"" + mode + "\"; expected \"authLogin\" or \"setupToken\"");
        }
        String profileId = raw.get("profileId") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        String profileName = raw.get("profileName") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        if ("setupToken".equals(mode) && profileId == null && profileName == null) {
            profileName = "Claude Code";
        }
        Path claudeBin = ProviderDiscovery.findProviderBinary("claude-code", "claude", null);
        if (claudeBin == null) {
            throw RpcException.invalidParams("claude CLI not found on PATH");
        }

        ActiveFlow old;
        ActiveFlow flow;
        synchronized (lock) {
            old = current;
            String id = "authflow-" + seq.getAndIncrement() + "-" + System.currentTimeMillis();
            flow = new ActiveFlow(id, providerId, mode, profileId, profileName);
            current = flow;
        }
        if (old != null && !old.isTerminal()) {
            old.markCancelled("replaced by a newer auth flow");
            old.cleanup(pty);
            publish(old);
        }

        try {
            launchFlow(flow, claudeBin);
        } catch (IOException e) {
            flow.markFailed("spawn-failed", "failed to start claude auth flow: " + e.getMessage(), null);
            flow.cleanup(pty);
            publish(flow);
            return flow.snapshot();
        }
        publish(flow);
        return flow.snapshot();
    }

    private Map<String, Object> status(Params p) {
        String flowId = p.raw().get("flowId") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        synchronized (lock) {
            if (current == null || (flowId != null && !flowId.equals(current.flowId))) {
                var out = new LinkedHashMap<String, Object>();
                out.put("flow", null);
                return out;
            }
            return Map.of("flow", current.snapshot());
        }
    }

    private Map<String, Object> submitCode(Params p) {
        String flowId = reqStr(p.raw(), "flowId");
        String code = reqStr(p.raw(), "code").strip();
        if (code.isEmpty()) {
            throw RpcException.invalidParams("code must not be empty");
        }
        ActiveFlow flow = requireActiveFlow(flowId);
        if (flow.ptyId < 0) {
            throw RpcException.invalidParams("auth flow is not accepting input");
        }
        try {
            pty.write(flow.ptyId, (code + "\r").getBytes(StandardCharsets.UTF_8));
        } catch (RuntimeException e) {
            throw RpcException.internal("failed to deliver verification code");
        }
        synchronized (lock) {
            if (!flow.isTerminal()) {
                flow.phase = "verifying";
                flow.acceptsCode = false;
            }
        }
        publish(flow);
        return flow.snapshot();
    }

    private Map<String, Object> deliverCallback(Params p) {
        String flowId = reqStr(p.raw(), "flowId");
        String query = reqStr(p.raw(), "query").strip();
        if (query.isEmpty()) {
            throw RpcException.invalidParams("query must not be empty");
        }
        ActiveFlow flow = requireActiveFlow(flowId);
        Integer port;
        synchronized (lock) {
            port = flow.callbackPort;
            if (port == null || port <= 0) {
                throw RpcException.invalidParams("auth flow has no loopback callback port");
            }
            flow.phase = "verifying";
        }
        publish(flow);
        String q = query.startsWith("?") ? query.substring(1) : query;
        URI target = URI.create("http://127.0.0.1:" + port + "/callback?" + q);
        try {
            var req = HttpRequest.newBuilder(target)
                    .timeout(CALLBACK_TIMEOUT)
                    .GET()
                    .build();
            HTTP.send(req, BodyHandlers.discarding());
        } catch (Exception e) {
            throw RpcException.internal("loopback callback replay failed: " + e.getMessage());
        }
        return flow.snapshot();
    }

    private Map<String, Object> cancel(Params p) {
        String flowId = p.raw().get("flowId") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        ActiveFlow flow;
        synchronized (lock) {
            if (current == null || (flowId != null && !flowId.equals(current.flowId))) {
                return Map.of("cancelled", false);
            }
            flow = current;
            if (!flow.isTerminal()) {
                flow.markCancelled(null);
            }
        }
        flow.cleanup(pty);
        publish(flow);
        var out = new LinkedHashMap<String, Object>();
        out.put("cancelled", true);
        out.put("flow", flow.snapshot());
        return out;
    }

    private ActiveFlow requireActiveFlow(String flowId) {
        synchronized (lock) {
            if (current == null || !flowId.equals(current.flowId)) {
                throw RpcException.notFound("auth flow not found: " + flowId);
            }
            if (current.isTerminal()) {
                throw RpcException.invalidParams("auth flow has already ended (" + current.phase + ")");
            }
            return current;
        }
    }

    private void launchFlow(ActiveFlow flow, Path claudeBin) throws IOException {
        Path tmpDir = Files.createTempDirectory("intentd-authflow-");
        flow.tempDir = tmpDir;
        Path urlFile = tmpDir.resolve("browser-url.txt");
        Path shim = tmpDir.resolve("browser-shim.sh");
        String script = "#!/bin/sh\nprintf '%s\\n' \"$1\" >> \"" + urlFile.toString().replace("\"", "\\\"") + "\"\n";
        Files.writeString(shim, script, StandardCharsets.UTF_8);
        try {
            Files.setPosixFilePermissions(shim, PosixFilePermissions.fromString("rwx------"));
        } catch (UnsupportedOperationException ignored) {
            shim.toFile().setExecutable(true, true);
        }

        var spec = new Spec("authflow:" + flow.flowId, claudeBin.toString());
        spec.args = "setupToken".equals(flow.mode) ? List.of("setup-token") : List.of("auth", "login", "--claudeai");
        spec.cwd = tmpDir.toString();
        spec.rows = 40;
        spec.cols = 512;
        spec.scrollbackBytes = 0;
        spec.listed = false;
        spec.env = List.of(Map.entry("BROWSER", shim.toString()),
                Map.entry("TERM", "xterm-256color"), Map.entry("NO_COLOR", "1"));
        spec.envRemove = List.of("XPC_FLAGS", "CLAUDECODE");
        spec.sink = bytes -> onOutput(flow, new String(bytes, StandardCharsets.UTF_8));

        long ptyId = pty.spawn(spec);
        flow.ptyId = ptyId;

        Thread.ofVirtual()
                .name("authflow-shim-" + flow.flowId)
                .start(() -> pollShim(flow, urlFile));
        Thread.ofVirtual()
                .name("authflow-wait-" + flow.flowId)
                .start(() -> awaitExit(flow, ptyId));
    }

    private void onOutput(ActiveFlow flow, String chunk) {
        String plain = ANSI_RE.matcher(chunk)
                              .replaceAll("")
                              .replace('\r', '\n');
        boolean changed = false;
        synchronized (lock) {
            if (flow.isTerminal()) {
                return;
            }
            flow.tail.append(plain);
            if (flow.tail.length() > 4096) {
                flow.tail.delete(0, flow.tail.length() - 4096);
            }
            String buf = flow.tail.toString();
            Matcher tok = SETUP_TOKEN_RE.matcher(buf);
            if (tok.find() && flow.capturedToken == null) {
                flow.capturedToken = tok.group(1);
            }
            Matcher urlM = OAUTH_URL_RE.matcher(buf);
            if (!urlM.find()) {
                urlM = URL_RE.matcher(buf);
                if (!urlM.find()) {
                    urlM = null;
                }
            }
            if (urlM != null) {
                String candidate = urlM.group();
                if (isAllowedAuthUrl(candidate)) {
                    if (flow.manualAuthUrl == null) {
                        flow.manualAuthUrl = candidate;
                        changed = true;
                    }
                    if ("preparing".equals(flow.phase)) {
                        flow.phase = "awaiting_browser";
                        changed = true;
                    }
                }
            }
            String lower = buf.toLowerCase(Locale.ROOT);
            if (!flow.acceptsCode
                    && (lower.contains("paste code") || lower.contains("enter code") || lower.contains("authentication code"))) {
                flow.acceptsCode = true;
                if ("preparing".equals(flow.phase)) {
                    flow.phase = "awaiting_browser";
                }
                changed = true;
            }
        }
        if (changed) {
            publish(flow);
        }
    }

    private void pollShim(ActiveFlow flow, Path urlFile) {
        long deadline = System.currentTimeMillis() + DEFAULT_TIMEOUT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (flow.isTerminal()) {
                return;
            }
            try {
                if (Files.exists(urlFile)) {
                    for (String line : Files.readAllLines(urlFile, StandardCharsets.UTF_8)) {
                        String u = line.strip();
                        if (isAllowedAuthUrl(u)) {
                            boolean changed = false;
                            synchronized (lock) {
                                if (!u.equals(flow.browserAuthUrl)) {
                                    flow.browserAuthUrl = u;
                                    flow.callbackPort = extractCallbackPort(u);
                                    if ("preparing".equals(flow.phase)) {
                                        flow.phase = "awaiting_browser";
                                    }
                                    changed = true;
                                }
                            }
                            if (changed) {
                                publish(flow);
                            }
                        }
                    }
                }
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException ignored) {
                // retry
            }
        }
    }

    private void awaitExit(ActiveFlow flow, long ptyId) {
        long deadline = System.currentTimeMillis() + DEFAULT_TIMEOUT.toMillis();
        Exit exit = null;
        while (System.currentTimeMillis() < deadline) {
            if (flow.isTerminal()) {
                return;
            }
            exit = pty.tryExit(ptyId);
            if (exit != null) {
                break;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        if (exit != null) {
            exit = pty.waitExit(ptyId, PtyHost.OUTPUT_EOF_WAIT, true);
        }
        synchronized (lock) {
            if (flow.isTerminal()) {
                return;
            }
            if (exit == null) {
                flow.phase = "timed_out";
                flow.finishedAt = Ids.now();
                flow.errorCode = "timed-out";
                flow.errorMessage = "Claude sign-in flow timed out";
            } else if (exit.success()) {
                if ("setupToken".equals(flow.mode)) {
                    if (flow.capturedToken != null && providers != null) {
                        try {
                            persistSetupToken(flow);
                            flow.phase = "succeeded";
                            flow.finishedAt = Ids.now();
                        } catch (RuntimeException e) {
                            flow.markFailed("profile-save-failed", e.getMessage(), null);
                        }
                    } else {
                        flow.markFailed("token-not-captured", "Claude setup-token exited without emitting a token",
                                redactDiagnostic(flow.tail.toString()));
                    }
                } else {
                    flow.phase = "succeeded";
                    flow.finishedAt = Ids.now();
                }
            } else {
                flow.markFailed("cli-failed", "Claude auth CLI exited with code " + exit.code(), redactDiagnostic(flow.tail.toString()));
            }
            flow.capturedToken = null;
        }
        flow.cleanup(pty);
        publish(flow);
    }

    private void persistSetupToken(ActiveFlow flow) {
        var env = new LinkedHashMap<String, Object>();
        env.put("CLAUDE_CODE_OAUTH_TOKEN", flow.capturedToken);
        if (flow.profileId != null) {
            var params = new LinkedHashMap<String, Object>();
            params.put("env", env);
            providers.update(flow.profileId, params);
            flow.providerRef = "claude-code@" + flow.profileId;
        } else {
            var params = new LinkedHashMap<String, Object>();
            params.put("baseProviderId", "claude-code");
            params.put("name", flow.profileName == null ? "Claude Code" : flow.profileName);
            params.put("env", env);
            Map<String, Object> created = providers.create(params);
            if (created.get("profile") instanceof Map<?, ?> prof && prof.get("id") instanceof String pid) {
                flow.profileId = pid;
                flow.providerRef = "claude-code@" + pid;
            }
        }
    }

    private void publish(ActiveFlow flow) {
        events.publish(EVENT_CHANGED, "", Map.of("flow", flow.snapshot()));
    }

    static boolean isAllowedAuthUrl(String raw) {
        try {
            URI u = URI.create(raw);
            return "https".equalsIgnoreCase(u.getScheme()) && u.getHost() != null && ALLOWED_HOSTS.contains(u.getHost().toLowerCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    static Integer extractCallbackPort(String authUrl) {
        try {
            String query = URI.create(authUrl).getRawQuery();
            if (query == null) {
                return null;
            }
            for (String pair : query.split("&")) {
                int eq = pair.indexOf('=');
                if (eq <= 0) {
                    continue;
                }
                if ("redirect_uri".equals(pair.substring(0, eq))) {
                    String decoded = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                    URI redir = URI.create(decoded);
                    if ("http".equalsIgnoreCase(redir.getScheme())
                            && ("localhost".equalsIgnoreCase(redir.getHost()) || "127.0.0.1".equals(redir.getHost()))
                            && redir.getPort() > 0
                            && redir.getPort() <= 65535) {
                        return redir.getPort();
                    }
                }
            }
        } catch (Exception ignored) {
            return null;
        }
        return null;
    }

    static String redactDiagnostic(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String s = ANY_SECRET_RE.matcher(raw).replaceAll("[redacted]");
        s = BEARER_RE.matcher(s).replaceAll("Bearer [redacted]");
        s = QUERY_SECRET_RE.matcher(s).replaceAll("$1=[redacted]");
        s = s.strip();
        if (s.length() > MAX_DIAGNOSTIC_CHARS) {
            s = s.substring(s.length() - MAX_DIAGNOSTIC_CHARS);
        }
        return s.isEmpty() ? null : s;
    }

    private static String reqStr(Map<String, Object> raw, String key) {
        if (raw.get(key) instanceof String s && !s.isBlank()) {
            return s;
        }
        throw RpcException.invalidParams("invalid params: " + key + " is required");
    }

    private static final class ActiveFlow {
        final String flowId;
        final String providerId;
        final String mode;
        final String startedAt = Ids.now();
        String profileId;
        String profileName;
        String providerRef;
        String phase = "preparing";
        String browserAuthUrl;
        String manualAuthUrl;
        Integer callbackPort;
        boolean acceptsCode;
        String finishedAt;
        String errorCode;
        String errorMessage;
        String errorDiagnostic;
        long ptyId = -1;
        Path tempDir;
        String capturedToken;
        final StringBuilder tail = new StringBuilder();

        ActiveFlow(String flowId, String providerId, String mode,
                   String profileId, String profileName) {
            this.flowId = flowId;
            this.providerId = providerId;
            this.mode = mode;
            this.profileId = profileId;
            this.profileName = profileName;
        }

        boolean isTerminal() {
            return "succeeded".equals(phase)
                    || "failed".equals(phase)
                    || "cancelled".equals(phase)
                    || "timed_out".equals(phase);
        }

        void markCancelled(String msg) {
            this.phase = "cancelled";
            this.finishedAt = Ids.now();
            this.capturedToken = null;
            if (msg != null) {
                this.errorCode = "cancelled";
                this.errorMessage = msg;
            }
        }

        void markFailed(String code, String msg, String diag) {
            this.phase = "failed";
            this.finishedAt = Ids.now();
            this.capturedToken = null;
            this.errorCode = code;
            this.errorMessage = msg;
            this.errorDiagnostic = diag;
        }

        void cleanup(PtyHost pty) {
            if (ptyId >= 0) {
                try {
                    pty.kill(ptyId);
                } catch (RuntimeException ignored) {
                    // already exited
                }
            }
            if (tempDir != null) {
                AdapterProbe.deleteTree(tempDir);
            }
        }

        Map<String, Object> snapshot() {
            var m = new LinkedHashMap<String, Object>();
            m.put("flowId", flowId);
            m.put("providerId", providerId);
            m.put("mode", mode);
            m.put("phase", phase);
            if (browserAuthUrl != null) {
                m.put("browserAuthUrl", browserAuthUrl);
            }
            if (manualAuthUrl != null) {
                m.put("manualAuthUrl", manualAuthUrl);
            }
            if (callbackPort != null) {
                m.put("callbackPort", (long) callbackPort);
            }
            m.put("acceptsCode", acceptsCode);
            if (profileId != null) {
                m.put("profileId", profileId);
            }
            if (providerRef != null) {
                m.put("providerRef", providerRef);
            }
            m.put("startedAt", startedAt);
            if (finishedAt != null) {
                m.put("finishedAt", finishedAt);
            }
            if (errorCode != null) {
                var err = new LinkedHashMap<String, Object>();
                err.put("code", errorCode);
                err.put("message", errorMessage);
                if (errorDiagnostic != null) {
                    err.put("diagnostic", errorDiagnostic);
                }
                m.put("error", err);
            }
            return m;
        }
    }
}
