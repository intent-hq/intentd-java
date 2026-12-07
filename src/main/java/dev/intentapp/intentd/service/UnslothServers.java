package dev.intentapp.intentd.service;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.logging.Logger;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.Workloads.Kind;

/**
 * The daemon-managed Unsloth servers (intentd {@code unsloth_server.rs} and
 * {@code unsloth_server/pool.rs}, monorepo#878, PROTOCOL §5.37): one server
 * per model, each the {@code unsloth} CLI ({@code unsloth run --model
 * <repo>:<quant> --disable-tools -p <port>}) plus the {@code llama-server} it
 * spawns. A start waits for the HTTP port, mints the opencode auth material
 * with {@code unsloth start opencode --no-launch --model <repo>} (which writes
 * {@code ~/.unsloth/studio/auth/agents/opencode/opencode.json}), and probes
 * {@code /v1/models} with the minted key until the model is loaded. A ready
 * server already on the configured port is adopted (never killed). The pool
 * keeps several servers within a memory budget, stops idle ones after 15
 * minutes and evicts the least recently used to make room.
 *
 * <p>Java-only test seam: {@code INTENTD_TEST_HF_API_BASE} replaces the
 * Hugging Face API base for the quant selection and the model catalog.
 */
final class UnslothServers {
    private static final Logger LOG = Logger.getLogger(UnslothServers.class.getName());

    static final int DEFAULT_PORT = 8888;
    static final Duration SERVER_UP_TIMEOUT = Duration.ofSeconds(120);
    static final Duration MODEL_READY_TIMEOUT = Duration.ofMinutes(30);
    static final Duration PROBE_INTERVAL = Duration.ofSeconds(2);
    static final Duration STATUS_UPDATE_INTERVAL = Duration.ofSeconds(15);
    static final Duration PROBE_REQUEST_TIMEOUT = Duration.ofSeconds(5);
    static final Duration ADOPT_MINT_TIMEOUT = Duration.ofSeconds(30);
    static final int OUTPUT_TAIL_LINES = 40;
    static final String HF_API_BASE = "https://huggingface.co";
    static final String HF_API_BASE_ENV = "INTENTD_TEST_HF_API_BASE";
    static final Duration HF_FILES_TIMEOUT = Duration.ofSeconds(8);
    static final String INSTALL_HINT = "install the Unsloth CLI and ensure `unsloth` is on PATH (https://docs.unsloth.ai/)";
    static final String UPDATE_HINT = "update Unsloth Studio and its bundled llama.cpp (`curl -fsSL https://unsloth.ai/install.sh | sh`, or `brew upgrade --cask unsloth` on macOS if installed via Homebrew) and retry";
    static final String LLAMA_MODEL_LOAD_PREFIX = "llama_model_load: error loading model:";
    static final String STOP_REQUESTED_ABORT = "unsloth server startup aborted: unsloth.stop was called";
    static final String START_API_KEY_MARKER_ENV = "_UNSLOTH_START_API_KEY_MARKER";
    static final String START_API_KEY_PREFIX = "UNSLOTH_START_API_KEY: ";
    static final long DOWNLOAD_RATE_WINDOW_NANOS = Duration.ofSeconds(15).toNanos();
    static final long DOWNLOAD_RATE_MIN_ELAPSED_NANOS = Duration.ofSeconds(1).toNanos();
    static final long FOOTPRINT_FACTOR = 3;
    static final Duration UNKNOWN_FOOTPRINT_TTL = Duration.ofSeconds(300);
    static final Duration IDLE_STOP_AFTER = Duration.ofMinutes(15);
    static final Duration IDLE_CHECK_EVERY = Duration.ofSeconds(60);
    static final int CAUSE_MAX_CHARS = 500;
    static final String SHUTTING_DOWN_ABORT = "unsloth server startup aborted: daemon is shutting down";
    static final double RAM_FIT_FRACTION = 0.7;
    static final double FIT_HEADROOM_BYTES = 1024.0 * 1024.0 * 1024.0;

    /** The {@code agent:stream:status} level of a progress message. */
    enum Level {
        INFO("info"),
        WARNING("warning");

        final String wire;

        Level(String wire) {
            this.wire = wire;
        }
    }

    interface StatusCallback {
        void accept(Level level, String message);
    }

    /** {@code UnslothEndpoint}: what the opencode config block needs. */
    record Endpoint(
            String baseUrl,
            String apiKey,
            String modelId,
            String displayName,
            Long limitContext,
            Long limitOutput,
            Long compactionReserved) {}

    /** {@code UnslothStatus}: one running server for {@code unsloth.status}. */
    record ServerStatus(
            String repoId,
            int port,
            Long pid,
            long uptimeSecs,
            String phase,
            double cpuPercent,
            long memoryBytes) {}

    /**
     * A failed start. {@code invalidInput} maps to intentd's {@code
     * Error::InvalidInput} ("invalid input: …", kept through the envelope),
     * otherwise {@code Error::Internal} ("internal error: …").
     */
    static final class StartError extends RuntimeException {
        final boolean invalidInput;

        StartError(String message, boolean invalidInput) {
            super(message, null, false, false);
            this.invalidInput = invalidInput;
        }

        String display() {
            return (invalidInput ? "invalid input: " : "internal error: ") + getMessage();
        }
    }

    static StartError missingBinary() {
        return new StartError("unsloth CLI not found — " + INSTALL_HINT, true);
    }

    static StartError shuttingDown() {
        return new StartError(SHUTTING_DOWN_ABORT, false);
    }

    static StartError stopRequested() {
        return new StartError(STOP_REQUESTED_ABORT, false);
    }

    static boolean isStopRequestedAbort(StartError e) {
        return !e.invalidInput && e.getMessage().startsWith(STOP_REQUESTED_ABORT);
    }

    static StartError serverStopped() {
        return new StartError("unsloth server startup aborted: its server was stopped", false);
    }

    static StartError portConflict(int port) {
        return new StartError(
                "port " + port + " is already in use by another process and no free port could be found — stop the process occupying port " + port + " and retry",
                true);
    }

    static boolean isShuttingDownAbort(StartError e) {
        return !e.invalidInput && e.getMessage().startsWith(SHUTTING_DOWN_ABORT);
    }

    // ---- configuration seams --------------------------------------------------------------------

    /** {@code UnslothConfig}: every external surface, overridable in tests. */
    static final class Config {
        Function<String, Path> resolveBinary = explicit -> ProviderDiscovery.findProviderBinary("unsloth", "unsloth", explicit);
        Path homeDir = ProviderDiscovery.home();
        int port = DEFAULT_PORT;
        Duration serverUpTimeout = SERVER_UP_TIMEOUT;
        Duration modelReadyTimeout = MODEL_READY_TIMEOUT;
        Duration probeInterval = PROBE_INTERVAL;
        Duration mintTimeout = MODEL_READY_TIMEOUT;
        Duration adoptMintTimeout = ADOPT_MINT_TIMEOUT;
        String hfApiBase = hfApiBase();
        Duration hfFilesTimeout = HF_FILES_TIMEOUT;
        Supplier<Long> totalMemoryBytes = () -> {
            long total = AgentRuntime.totalMemoryBytes();
            return total > 0 ? total : null;
        };
        IntPredicate portIsFree = UnslothServers::loopbackPortIsFree;
        Supplier<Integer> pickFreePort = UnslothServers::pickFreeLoopbackPort;
        ReentrantLock mintLock = new ReentrantLock();

        /** The same seams on another port (the pool's per-model config). */
        Config withPort(int p) {
            var c = new Config();
            c.resolveBinary = resolveBinary;
            c.homeDir = homeDir;
            c.port = p;
            c.serverUpTimeout = serverUpTimeout;
            c.modelReadyTimeout = modelReadyTimeout;
            c.probeInterval = probeInterval;
            c.mintTimeout = mintTimeout;
            c.adoptMintTimeout = adoptMintTimeout;
            c.hfApiBase = hfApiBase;
            c.hfFilesTimeout = hfFilesTimeout;
            c.totalMemoryBytes = totalMemoryBytes;
            c.portIsFree = portIsFree;
            c.pickFreePort = pickFreePort;
            c.mintLock = mintLock;
            return c;
        }
    }

    static String hfApiBase() {
        String seam = System.getenv(HF_API_BASE_ENV);
        return seam != null && !seam.isBlank()
                ? seam.strip()
                : HF_API_BASE;
    }

    static boolean loopbackPortIsFree(int port) {
        try (var s = new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    static Integer pickFreeLoopbackPort() {
        try (var s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return s.getLocalPort();
        } catch (IOException e) {
            return null;
        }
    }

    // ---- pure helpers ---------------------------------------------------------------------------

    /** {@code default_quant_variant}: the Unsloth CLI's own default. */
    static String defaultQuantVariant(String repoId) {
        return repoId.startsWith("unsloth/") ? "UD-Q4_K_XL" : "Q4_K_M";
    }

    private static final List<String> FULL_PRECISION_TAGS = List.of("BF16", "F16", "F32");

    static boolean isVariantToken(String tag) {
        if (FULL_PRECISION_TAGS.contains(tag)) {
            return true;
        }
        String rest = tag.startsWith("IQ")
                ? tag.substring(2)
                : tag.startsWith("TQ")
                        ? tag.substring(2)
                        : tag.startsWith("Q") ? tag.substring(1) : null;
        return rest != null
                && !rest.isEmpty()
                && Character.isDigit(rest.charAt(0))
                && rest.chars().allMatch(c -> c < 0x80 && (Character.isLetterOrDigit(c) || c == '_'));
    }

    private static boolean allDigits(String t) {
        return !t.isEmpty() && t.chars().allMatch(c -> c >= '0' && c <= '9');
    }

    /** {@code quant_tag_from_gguf_path}. */
    static String quantTagFromGgufPath(String path) {
        int slash = path.lastIndexOf('/');
        String dir = slash >= 0 ? path.substring(0, slash) : null;
        String file = slash >= 0 ? path.substring(slash + 1) : path;
        String stem;
        if (file.endsWith(".gguf")) {
            stem = file.substring(0, file.length() - 5);
        } else if (file.endsWith(".GGUF")) {
            stem = file.substring(0, file.length() - 5);
        } else {
            return null;
        }
        var tokens = new ArrayList<>(List.of(stem.split("-", -1)));
        int n = tokens.size();
        if (n >= 3
                && tokens.get(n - 2).equalsIgnoreCase("of")
                && allDigits(tokens.get(n - 1))
                && allDigits(tokens.get(n - 3))) {
            tokens.subList(n - 3, n).clear();
        }
        if (tokens.isEmpty()) {
            return null;
        }
        String tag = tokens.removeLast().toUpperCase(Locale.ROOT);
        if (isVariantToken(tag)) {
            return !tokens.isEmpty() && tokens.getLast().equalsIgnoreCase("UD")
                    ? "UD-" + tag
                    : tag;
        }
        if (dir == null) {
            return null;
        }
        String dirName = dir.substring(dir.lastIndexOf('/') + 1).toUpperCase(Locale.ROOT);
        return isVariantToken(dirName.startsWith("UD-") ? dirName.substring(3) : dirName) ? dirName : null;
    }

    /**
     * {@code parse_repo_quant_sizes}: bytes per quant tag from a per-repo
     * listing.
     */
    static TreeMap<String, Long> parseRepoQuantSizes(String body) {
        var sizes = new TreeMap<String, Long>();
        Object root;
        try {
            root = Json.parse(body);
        } catch (RuntimeException e) {
            return sizes;
        }
        if (!(root instanceof Map<?, ?> m) || !(m.get("siblings") instanceof List<?> siblings)) {
            return sizes;
        }
        for (Object entry : siblings) {
            if (!(entry instanceof Map<?, ?> e)
                    || !(e.get("rfilename") instanceof String path)
                    || !(e.get("size") instanceof Number size)
                    || !(size instanceof Long)
                    || size.longValue() < 0) {
                continue;
            }
            String tag = quantTagFromGgufPath(path);
            if (tag != null) {
                sizes.merge(tag, size.longValue(), Long::sum);
            }
        }
        return sizes;
    }

    /** {@code gguf_bytes_fit_within_ram}. */
    static boolean ggufBytesFitWithinRam(long modelBytes, long totalRam) {
        return (double) modelBytes + FIT_HEADROOM_BYTES <= (double) totalRam * RAM_FIT_FRACTION;
    }

    /** {@code ram_budget_bytes}. */
    static long ramBudgetBytes(long totalRam) {
        return (long) Math.max(0.0, (double) totalRam * RAM_FIT_FRACTION - FIT_HEADROOM_BYTES);
    }

    /** {@code best_fitting_quant}. */
    static String bestFittingQuant(Map<String, Long> sizes, Long totalRam) {
        if (totalRam == null) {
            return null;
        }
        var candidates = new ArrayList<Map.Entry<String, Long>>();
        for (var e : sizes.entrySet()) {
            String bare = e.getKey().startsWith("UD-") ? e.getKey().substring(3) : e.getKey();
            if (!FULL_PRECISION_TAGS.contains(bare)) {
                candidates.add(e);
            }
        }
        // max_by_key((size, is_ud)) keeps the last of equal keys; min_by_key((size, !is_ud)) the first.
        Map.Entry<String, Long> best = null;
        for (var e : candidates) {
            if (ggufBytesFitWithinRam(e.getValue(), totalRam) && (best == null || compareFit(e, best) >= 0)) {
                best = e;
            }
        }
        if (best != null) {
            return best.getKey();
        }
        Map.Entry<String, Long> smallest = null;
        for (var e : candidates) {
            if (smallest == null
                    || e.getValue() < smallest.getValue()
                    || e.getValue().equals(smallest.getValue()) && e.getKey().startsWith("UD-") && !smallest.getKey().startsWith("UD-")) {
                smallest = e;
            }
        }
        return smallest == null ? null : smallest.getKey();
    }

    private static int compareFit(Map.Entry<String, Long> a, Map.Entry<String, Long> b) {
        int c = Long.compare(a.getValue(), b.getValue());
        return c != 0 ? c : Boolean.compare(a.getKey().startsWith("UD-"),
                b.getKey().startsWith("UD-"));
    }

    /** {@code generated_config_path}. */
    static Path generatedConfigPath(Path home) {
        return home.resolve(".unsloth")
                   .resolve("studio")
                   .resolve("auth")
                   .resolve("agents")
                   .resolve("opencode")
                   .resolve("opencode.json");
    }

    /** {@code parse_generated_config}. */
    static Endpoint parseGeneratedConfig(String body, String servedRepo) {
        Object root;
        try {
            root = Json.parse(body);
        } catch (RuntimeException e) {
            throw new StartError("unsloth generated opencode.json is not valid JSON: " + e.getMessage(), false);
        }
        Map<?, ?> provider = null;
        if (root instanceof Map<?, ?> r && r.get("provider") instanceof Map<?, ?> p) {
            if (p.get("unsloth-studio") instanceof Map<?, ?> studio && studio.get("options") != null) {
                provider = studio;
            } else {
                for (Object v : p.values()) {
                    if (v instanceof Map<?, ?> block && block.get("options") != null) {
                        provider = block;
                        break;
                    }
                }
            }
        }
        if (provider == null) {
            throw new StartError("unsloth generated opencode.json has no provider block with options", false);
        }
        Map<?, ?> options = provider.get("options") instanceof Map<?, ?> o ? o : Map.of();
        if (!(options.get("baseURL") instanceof String baseUrl) || baseUrl.isEmpty()) {
            throw new StartError("unsloth generated opencode.json is missing options.baseURL", false);
        }
        if (!(options.get("apiKey") instanceof String apiKey) || apiKey.isEmpty()) {
            throw new StartError("unsloth generated opencode.json is missing options.apiKey", false);
        }
        Map<?, ?> model = null;
        if (provider.get("models") instanceof Map<?, ?> models) {
            if (models.get(servedRepo) instanceof Map<?, ?> exact) {
                model = exact;
            } else if (models.size() == 1 && models.values()
                    .iterator()
                    .next() instanceof Map<?, ?> sole) {
                model = sole;
            }
        }
        String display = model != null && model.get("name") instanceof String s
                ? s
                : null;
        Long context = null;
        Long output = null;
        if (model != null
                && model.get("limit") instanceof Map<?, ?> limit
                && limit.get("context") instanceof Long c
                && c >= 0
                && limit.get("output") instanceof Long o
                && o >= 0) {
            context = c;
            output = o;
        }
        Long reserved = root instanceof Map<?, ?> r
                        && r.get("compaction") instanceof Map<?, ?> comp
                        && comp.get("reserved") instanceof Long v
                        && v >= 0
                ? v
                : null;
        return new Endpoint(baseUrl, apiKey, servedRepo, display, context, output,
                reserved);
    }

    /**
     * {@code redact_key_material}: every {@code sk-…} token becomes {@code
     * sk-[redacted]}.
     */
    static String redactKeyMaterial(String text) {
        var out = new StringBuilder();
        int i = 0;
        while (true) {
            int idx = text.indexOf("sk-", i);
            if (idx < 0) {
                out.append(text, i, text.length());
                return out.toString();
            }
            out.append(text, i, idx).append("sk-[redacted]");
            int end = idx + 3;
            while (end < text.length()) {
                char c = text.charAt(end);
                if (c < 0x80
                        && (Character.isLetterOrDigit(c) || c == '-' || c == '_')) {
                    end++;
                } else {
                    break;
                }
            }
            i = end;
        }
    }

    static String stripAnsi(String line) {
        var out = new StringBuilder(line.length());
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '\u001b') {
                if (i + 1 < line.length() && line.charAt(i + 1) == '[') {
                    i += 2;
                    while (i < line.length() && !(line.charAt(i) >= '@' && line.charAt(i) <= '~')) {
                        i++;
                    }
                } else {
                    i++;
                }
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    static boolean isPythonExceptionLine(String line) {
        int sep = line.indexOf(": ");
        String name = sep >= 0 ? line.substring(0, sep) : line;
        String ident = name.substring(name.lastIndexOf('.') + 1);
        boolean suffix = ident.endsWith("ExceptionGroup");
        for (String s : List.of("Error", "Exception", "Interrupt", "Exit", "Timeout")) {
            suffix |= ident.length() > s.length() && ident.endsWith(s);
        }
        return suffix
                && !name.isEmpty()
                && (Character.isLetter(name.charAt(0)) && name.charAt(0) < 0x80 || name.charAt(0) == '_')
                && name.chars().allMatch(c ->
                        c < 0x80
                                && (Character.isLetterOrDigit(c) || c == '_' || c == '.'));
    }

    static String truncateChars(String text, int max) {
        int cps = text.codePointCount(0, text.length());
        if (cps <= max) {
            return text;
        }
        return text.substring(0, text.offsetByCodePoints(0, max)) + "…";
    }

    record TailSnapshot(String cause, String llamaLoadError, String tail) {}

    /** {@code OutputCapture}: a rolling tail plus the crash's root cause. */
    static final class OutputCapture {
        final ArrayDeque<String> tail = new ArrayDeque<>();
        String cause;
        String llamaLoadError;
        volatile String earlyApiKey;
        boolean chained;
        boolean newTraceback;

        synchronized void push(String line) {
            String trimmed = stripAnsi(line).stripTrailing();
            String trimmedBoth = trimmed.strip();
            if (trimmedBoth.startsWith(START_API_KEY_PREFIX)) {
                String k = trimmedBoth.substring(START_API_KEY_PREFIX.length()).strip();
                if (k.startsWith("sk-") && k.chars().noneMatch(Character::isWhitespace)) {
                    earlyApiKey = k;
                }
                return;
            }
            String llamaDetail = extractLlamaModelLoadDetailFromPlain(trimmed);
            if (llamaDetail != null) {
                llamaLoadError = llamaDetail;
            }
            if (trimmed.equals("The above exception was the direct cause of the following exception:") || trimmed.equals("During handling of the above exception, another exception occurred:")) {
                chained = true;
            } else if (trimmed.endsWith("Traceback (most recent call last):")) {
                newTraceback |= !chained;
                chained = false;
            } else if (isPythonExceptionLine(trimmed)) {
                if (cause == null || newTraceback) {
                    cause = truncateChars(trimmed, CAUSE_MAX_CHARS);
                }
                newTraceback = false;
                chained = false;
            }
            if (tail.size() >= OUTPUT_TAIL_LINES) {
                tail.pollFirst();
            }
            tail.addLast(line);
        }

        synchronized TailSnapshot snapshot() {
            return new TailSnapshot(cause, llamaLoadError, String.join("\n", tail));
        }
    }

    static String extractLlamaModelLoadDetail(String line) {
        return extractLlamaModelLoadDetailFromPlain(stripAnsi(line)
                .stripTrailing());
    }

    static String extractLlamaModelLoadDetailFromPlain(String plain) {
        int prefixIdx = plain.lastIndexOf(LLAMA_MODEL_LOAD_PREFIX);
        if (prefixIdx < 0) {
            return null;
        }
        for (int braceIdx = plain.indexOf('{');
             braceIdx >= 0 && braceIdx < prefixIdx;
             braceIdx = plain.indexOf('{', braceIdx + 1)) {
            try {
                Object parsed = Json.parse(plain.substring(braceIdx));
                if (parsed instanceof Map<?, ?> map && map.get("detail") instanceof String detail && detail.contains(LLAMA_MODEL_LOAD_PREFIX)) {
                    String last = null;
                    for (String l : detail.split("\\R")) {
                        String d = extractLlamaModelLoadDetailInline(l);
                        if (d != null) {
                            last = d;
                        }
                    }
                    if (last != null) {
                        return last;
                    }
                }
            } catch (RuntimeException ignored) {
                // Not valid standalone JSON at this brace.
            }
        }
        String after = plain.substring(prefixIdx + LLAMA_MODEL_LOAD_PREFIX.length());
        String raw = after;
        if (plain.substring(0, prefixIdx).contains("{\"")) {
            int cut = after.length();
            int n = after.indexOf("\\n");
            if (n >= 0 && n < cut) {
                cut = n;
            }
            int r = after.indexOf("\\r");
            if (r >= 0 && r < cut) {
                cut = r;
            }
            raw = after.substring(0, cut);
        }
        String detail = raw.strip();
        return detail.isEmpty() ? null : truncateChars(detail, CAUSE_MAX_CHARS);
    }

    private static String extractLlamaModelLoadDetailInline(String line) {
        String plain = stripAnsi(line);
        int idx = plain.lastIndexOf(LLAMA_MODEL_LOAD_PREFIX);
        if (idx < 0) {
            return null;
        }
        String detail = plain.substring(idx + LLAMA_MODEL_LOAD_PREFIX.length()).strip();
        return detail.isEmpty() ? null : truncateChars(detail, CAUSE_MAX_CHARS);
    }

    private static String extractLlamaModelLoadDetailFromText(String text) {
        if (text == null) {
            return null;
        }
        String last = null;
        for (String l : text.split("\\R")) {
            String d = extractLlamaModelLoadDetail(l);
            if (d != null) {
                last = d;
            }
        }
        return last;
    }

    private static boolean isOutdatedLlamaCppError(String detail) {
        String lower = detail.toLowerCase(Locale.ROOT);
        return lower.contains("unknown pre-tokenizer type")
                || lower.contains("unknown model architecture")
                || lower.contains("unknown tokenizer type")
                || lower.contains("unknown model type")
                || lower.contains("unsupported gguf version");
    }

    static StartError formatStartupFailure(String repoId, StartError err, TailSnapshot snapshot,
            boolean shuttingDown) {
        String tail = redactKeyMaterial(snapshot.tail());
        boolean isAbort = shuttingDown || isShuttingDownAbort(err) || isStopRequestedAbort(err);
        String llamaDetail = snapshot.llamaLoadError() != null ? snapshot.llamaLoadError() : extractLlamaModelLoadDetailFromText(err.getMessage());
        if (!isAbort && llamaDetail != null && isOutdatedLlamaCppError(llamaDetail)) {
            String detail = redactKeyMaterial(llamaDetail);
            String headline = "Unsloth's llama-server does not support model " + repoId + " (" + detail + ") — " + UPDATE_HINT;
            return new StartError(tail.isEmpty() ? headline : headline + "\nserver output tail:\n" + tail, true);
        }
        if (tail.isEmpty()) {
            return err;
        }
        String causeText = isAbort
                ? snapshot.cause()
                : (llamaDetail != null ? LLAMA_MODEL_LOAD_PREFIX + " " + llamaDetail : snapshot.cause());
        String cause = causeText == null ? "" : "\ncause: " + redactKeyMaterial(causeText);
        return new StartError(err.getMessage() + cause + "\nserver output tail:\n" + tail, err.invalidInput);
    }

    // ---- HTTP -----------------------------------------------------------------------------------

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(PROBE_REQUEST_TIMEOUT)
            .followRedirects(HttpClient.Redirect.NORMAL)
            .build();

    /** {@code probe_status}: the HTTP status, or null on a connect/timeout error. */
    static Integer probeStatus(String url, String apiKey) {
        try {
            var req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(PROBE_REQUEST_TIMEOUT)
                    .GET();
            if (apiKey != null) {
                req.header("Authorization", "Bearer " + apiKey);
            }
            return HTTP.send(req.build(), BodyHandlers.discarding()).statusCode();
        } catch (IOException | IllegalArgumentException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    enum Probe {
        READY,
        UP_NOT_READY,
        DOWN
    }

    static Probe classifyProbe(Integer status) {
        return status == null
                ? Probe.DOWN
                : status == 200 ? Probe.READY : Probe.UP_NOT_READY;
    }

    /** {@code fetch_repo_file_listing}: {@code /api/models/<repo>?blobs=true}. */
    static String fetchRepoFileListing(Config config, String repoId) throws IOException {
        var client = HttpClient.newBuilder()
                .connectTimeout(config.hfFilesTimeout)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
        var req = HttpRequest.newBuilder(URI.create(config.hfApiBase + "/api/models/" + repoId + "?blobs=true"))
                .timeout(config.hfFilesTimeout)
                .header("Accept", "application/json")
                .GET()
                .build();
        try {
            var resp = client.send(req, BodyHandlers.ofString());
            if (resp.statusCode() < 200 || resp.statusCode() > 299) {
                throw new IOException("huggingface returned " + resp.statusCode());
            }
            return resp.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted");
        } catch (IllegalArgumentException e) {
            throw new IOException(e.getMessage());
        }
    }

    // ---- process helpers ------------------------------------------------------------------------

    static boolean pidIsAlive(long pid) {
        return ProcessHandle.of(pid)
                .map(ProcessHandle::isAlive)
                .orElse(false);
    }

    /** CPU jiffies (utime + stime) of a pid, or -1. */
    private static long cpuTicks(long pid) {
        try {
            String stat = Files.readString(Path.of("/proc/" + pid + "/stat"));
            String[] f = stat.substring(stat.lastIndexOf(')') + 2).split(" ");
            return Long.parseLong(f[11]) + Long.parseLong(f[12]);
        } catch (IOException | RuntimeException e) {
            return -1;
        }
    }

    /**
     * {@code sample_process_tree}: CPU percent (100 = one core) and RSS over
     * root + descendants.
     */
    static double[] sampleProcessTree(long root) {
        var pids = new ArrayList<Long>();
        pids.add(root);
        ProcessHandle.of(root).ifPresent(h -> h.descendants().forEach(d -> pids.add(d.pid())));
        var before = new HashMap<Long, Long>();
        for (long p : pids) {
            before.put(p, cpuTicks(p));
        }
        long t0 = System.nanoTime();
        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        double seconds = (System.nanoTime() - t0) / 1e9;
        double cpu = 0;
        long mem = 0;
        for (long p : pids) {
            long a = before.get(p);
            long b = cpuTicks(p);
            if (a >= 0 && b >= a && seconds > 0) {
                cpu += (b - a) / 100.0 / seconds * 100.0;
            }
            Long rss = AgentMemory.rssBytes(p);
            if (rss != null) {
                mem += rss;
            }
        }
        return new double[] {cpu, mem};
    }

    /** {@code kill_server_child}: TERM the tree, wait 2 s, KILL what is left. */
    static void killTree(Process child) {
        var tree = new ArrayList<ProcessHandle>();
        child.descendants().forEach(tree::add);
        child.destroy();
        tree.forEach(ProcessHandle::destroy);
        try {
            child.waitFor(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        child.destroyForcibly();
        tree.forEach(ProcessHandle::destroyForcibly);
        try {
            child.waitFor(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static Path childWorkingDir(Path home) {
        if (home == null) {
            return Path.of(System.getProperty("java.io.tmpdir"));
        }
        Path studio = home.resolve(".unsloth").resolve("studio");
        try {
            Files.createDirectories(studio);
            return studio;
        } catch (IOException e) {
            LOG.warning("cannot create unsloth studio dir, running unsloth from the temp dir: " + e.getMessage());
            return Path.of(System.getProperty("java.io.tmpdir"));
        }
    }

    private static List<String> argv(List<String> base) {
        var argv = new ArrayList<String>();
        if (Files.isExecutable(Path.of("/usr/bin/setsid"))) {
            argv.add("/usr/bin/setsid");
        }
        argv.addAll(base);
        return Workloads.wrap(Kind.MODEL_SERVER, argv);
    }

    private static void drain(InputStream in, OutputCapture capture) {
        Thread.ofVirtual()
                .name("unsloth-output")
                .start(() -> {
                    try (var r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                        String line;
                        while ((line = r.readLine()) != null) {
                            capture.push(line);
                        }
                    } catch (IOException e) {
                        // the child is gone
                    }
                });
    }

    // ---- one model's server (UnslothServerManager) ----------------------------------------------

    /**
     * {@code ManagedServer}: the child (null when adopted) and what it was
     * started with.
     */
    static final class Managed {
        final Process child;
        final String repoId;
        String quant = "";
        Endpoint endpoint;
        final OutputCapture output = new OutputCapture();
        final long startedAt = System.nanoTime();
        final int port;

        Managed(Process child, String repoId, int port) {
            this.child = child;
            this.repoId = repoId;
            this.port = port;
        }

        boolean isAlive() {
            return child == null || child.isAlive();
        }

        Long pid() {
            return child == null ? null : child.pid();
        }
    }

    /**
     * Live model download progress poller ({@code DownloadProgressPoller}, #4175):
     * queries {@code /api/hub/gguf-download-progress} (or {@code /api/models/...}
     * on 404) and formats percentage, total size and 15 s sliding-window rate.
     */
    static final class DownloadProgressPoller {
        private final String repoId;
        private final String quant;
        private final ArrayDeque<long[]> samples = new ArrayDeque<>();
        private String prefix = "/api/hub";
        private boolean httpDisabled;
        private long lastExpected;
        private boolean sawDownload;
        private boolean announcedLoading;
        private String lastEmitted;

        DownloadProgressPoller(String repoId, String quant) {
            this.repoId = repoId;
            this.quant = quant == null ? "" : quant;
        }

        boolean hasProgress() {
            return sawDownload || lastEmitted != null;
        }

        boolean poll(int port, String apiKey, StatusCallback status) {
            if (httpDisabled || apiKey == null || apiKey.isEmpty()) {
                return false;
            }
            try {
                String encRepo = URLEncoder.encode(repoId, StandardCharsets.UTF_8);
                String path = quant.isEmpty() ? prefix + "/download-progress?repo_id=" + encRepo : prefix + "/gguf-download-progress?repo_id=" + encRepo + "&quant=" + URLEncoder.encode(quant, StandardCharsets.UTF_8);
                var req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                        .timeout(PROBE_REQUEST_TIMEOUT)
                        .header("Authorization", "Bearer " + apiKey)
                        .GET()
                        .build();
                var resp = HTTP.send(req, BodyHandlers.ofString());
                if (resp.statusCode() == 404 && prefix.equals("/api/hub")) {
                    prefix = "/api/models";
                    return false;
                }
                if (resp.statusCode() == 404 || resp.statusCode() == 401 || resp.statusCode() == 403) {
                    httpDisabled = true;
                    return false;
                }
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    return false;
                }
                if (!(Json.parse(resp.body()) instanceof Map<?, ?> m)) {
                    return false;
                }
                long downloaded = m.get("downloaded_bytes") instanceof Number n ? n.longValue() : 0L;
                long completed = m.get("completed_bytes") instanceof Number n ? n.longValue() : 0L;
                long expected = Math.max(lastExpected, m.get("expected_bytes") instanceof Number n ? n.longValue() : 0L);
                lastExpected = expected;
                double progress = m.get("progress") instanceof Number n ? n.doubleValue() : 0.0;
                boolean completeOnDisk = Boolean.TRUE.equals(m.get("complete_on_disk"));
                String msg = recordReading(downloaded, completed, expected, progress, completeOnDisk,
                        System.nanoTime());
                if (msg != null && !msg.equals(lastEmitted)) {
                    lastEmitted = msg;
                    status.accept(Level.INFO, msg);
                    return true;
                }
            } catch (Exception ignored) {
                // Best-effort progress only; never fail startup.
            }
            return false;
        }

        private String recordReading(long downloaded, long completed, long expected,
                double progress, boolean completeOnDisk, long nowNanos) {
            boolean active = downloaded > 0 && !completeOnDisk && downloaded > completed;
            if (!active) {
                if (!sawDownload) {
                    return null;
                }
                boolean finished = completeOnDisk
                        || (downloaded > 0
                                && completed >= downloaded
                                && (expected == 0 || downloaded >= expected));
                if (finished && !announcedLoading) {
                    announcedLoading = true;
                    return "Loading model " + repoId + "…";
                }
                return null;
            }
            sawDownload = true;
            samples.addLast(new long[] {nowNanos, downloaded});
            while (samples.size() > 2 && nowNanos - samples.peekFirst()[0] > DOWNLOAD_RATE_WINDOW_NANOS) {
                samples.pollFirst();
            }
            String rate = null;
            if (samples.size() >= 2) {
                long[] first = samples.peekFirst();
                long[] last = samples.peekLast();
                long elapsed = last[0] - first[0];
                long delta = last[1] - first[1];
                if (elapsed >= DOWNLOAD_RATE_MIN_ELAPSED_NANOS && delta > 0) {
                    double bps = delta / (elapsed / 1e9);
                    if (Double.isFinite(bps) && bps > 0) {
                        rate = formatBytes(Math.max(1L, Math.round(bps))) + "/s";
                    }
                }
            }
            Integer pct = null;
            String totalSize = null;
            if (expected > 0) {
                double frac = Double.isFinite(progress) && progress > 0.0
                        ? Math.min(1.0, Math.max(0.0, progress))
                        : Math.min(0.99, Math.max(0.0, (double) downloaded / expected));
                pct = (int) Math.min(100, Math.max(0, Math.floor(frac * 100.0)));
                totalSize = formatBytes(expected);
            }
            if (pct != null && totalSize != null && rate != null) {
                return "Downloading model "
                        + repoId
                        + "… "
                        + pct
                        + "% of "
                        + totalSize
                        + " ("
                        + rate
                        + ")";
            }
            if (pct != null && totalSize != null) {
                return "Downloading model " + repoId + "… " + pct + "% of " + totalSize;
            }
            if (rate != null) {
                return "Downloading model " + repoId + "… (" + rate + ")";
            }
            return "Downloading model " + repoId + "…";
        }

        static String formatBytes(long bytes) {
            String[] units = {"B", "KB", "MB", "GB", "TB"};
            if (bytes < 1024) {
                return bytes + " B";
            }
            double val = bytes;
            int u = 0;
            while (val >= 1024.0 && u + 1 < units.length) {
                val /= 1024.0;
                u++;
            }
            return u <= 1 ? String.format(Locale.ROOT, "%.0f %s", val, units[u]) : String.format(Locale.ROOT, "%.1f %s", val, units[u]);
        }
    }

    record Identity(String repoId, Long pid, long startedAt,
                    int port) {}

    /**
     * A failed wait: {@code preserve} keeps a still-alive server for a retry to
     * attach to.
     */
    static final class StartupFailure extends RuntimeException {
        final StartError error;
        final boolean preserve;

        StartupFailure(StartError error, boolean preserve) {
            super(error.getMessage(), null, false, false);
            this.error = error;
            this.preserve = preserve;
        }
    }

    enum WaitError {
        CHILD_EXITED,
        TIMED_OUT,
        SHUTTING_DOWN,
        STOP_REQUESTED
    }

    /**
     * {@code UnslothServerManager}: one model's server, serialized by {@code
     * state}.
     */
    static final class Manager {
        final Config config;
        final ReentrantLock state = new ReentrantLock();
        Managed server;
        final Map<String, String> quantCache = new ConcurrentHashMap<>();
        final AtomicBoolean shuttingDown = new AtomicBoolean();
        final AtomicBoolean stopRequested = new AtomicBoolean();
        volatile String phase;
        volatile Identity identity;

        Manager(Config config) {
            this.config = config;
        }

        boolean isShuttingDown() {
            return shuttingDown.get();
        }

        /** {@code owned_and_ready}: null when gone, TRUE when started here and ready. */
        Boolean ownedAndReady() {
            Identity id = identity;
            if (id == null) {
                return null;
            }
            if (id.pid() != null) {
                return pidIsAlive(id.pid()) ? "ready".equals(phase) : null;
            }
            return false;
        }

        ServerStatus statusSnapshot() {
            Identity id = identity;
            if (id == null || (id.pid() != null && !pidIsAlive(id.pid()))) {
                return null;
            }
            String p = phase == null ? "starting" : phase;
            double[] sample = id.pid() != null ? sampleProcessTree(id.pid()) : new double[] {0, 0};
            return new ServerStatus(
                    id.repoId(),
                    id.port(),
                    id.pid(),
                    (System.nanoTime() - id.startedAt()) / 1_000_000_000L,
                    p,
                    sample[0],
                    (long) sample[1]);
        }

        /** {@code has_live_server}: a start or stop under way, or a live child. */
        boolean hasLiveServer() {
            if (!state.tryLock()) {
                return true;
            }
            try {
                return server != null && server.isAlive();
            } finally {
                state.unlock();
            }
        }

        void requestShutdown() {
            shuttingDown.set(true);
        }

        void shutdown() {
            shuttingDown.set(true);
            state.lock();
            try {
                if (server != null) {
                    LOG.info("shutting down managed unsloth server: " + server.repoId);
                    if (server.child != null) {
                        killTree(server.child);
                    }
                    server = null;
                    phase = null;
                    identity = null;
                }
            } finally {
                state.unlock();
            }
        }

        private void setIdentity(Managed m) {
            identity = m == null ? null : new Identity(m.repoId, m.pid(), m.startedAt, m.port);
        }

        /** {@code ensure_endpoint}. */
        Endpoint ensureEndpoint(String repoId, String cliOverride, int attachedAgents,
                                StatusCallback status) {
            if (isShuttingDown()) {
                throw shuttingDown();
            }
            state.lock();
            try {
                boolean attach = false;
                if (server != null && server.repoId.equals(repoId) && server.isAlive()) {
                    if (server.endpoint != null) {
                        if (server.child != null || adoptedStillReady(server.port, server.endpoint)) {
                            return server.endpoint;
                        }
                    } else {
                        attach = true;
                    }
                }
                if (attach) {
                    LOG.info("attaching to already-starting unsloth server instead of respawning (retry reuse): " + repoId);
                } else if (server != null) {
                    Managed old = server;
                    server = null;
                    if (old.child != null
                            && !old.repoId.equals(repoId)
                            && old.isAlive()
                            && attachedAgents > 0) {
                        status.accept(Level.WARNING, "Switching Unsloth model from "
                                + old.repoId
                                + " to "
                                + repoId
                                + " restarts the local server — "
                                + attachedAgents
                                + " live agent session"
                                + (attachedAgents == 1 ? "" : "s")
                                + " on "
                                + old.repoId
                                + " will lose the loaded model");
                    }
                    if (old.child != null) {
                        killTree(old.child);
                    }
                    phase = null;
                    identity = null;
                }
                Path binary = config.resolveBinary.apply(cliOverride);
                if (binary == null) {
                    throw missingBinary();
                }
                if (attach) {
                    status.accept(Level.INFO, "Unsloth server for " + repoId + " is already starting; waiting for it to become ready…");
                } else {
                    status.accept(Level.INFO, "Starting Unsloth server for " + repoId + "…");
                    String quant = resolveQuantVariant(repoId);
                    int configured = config.port;
                    int port;
                    if (config.portIsFree.test(configured)) {
                        port = configured;
                    } else {
                        Managed adopted = tryAdopt(binary, repoId, configured, status);
                        if (adopted != null) {
                            status.accept(Level.INFO, "Reusing the Unsloth server already running on port " + configured + " — it serves " + repoId);
                            LOG.info("adopted existing unsloth server on the configured port " + configured + " for " + repoId);
                            server = adopted;
                            setIdentity(adopted);
                            phase = "ready";
                            return adopted.endpoint;
                        }
                        Integer picked = config.pickFreePort.get();
                        if (picked == null) {
                            throw portConflict(configured);
                        }
                        status.accept(Level.INFO, "Port " + configured + " is in use by another process; starting the Unsloth server on port " + picked + " instead");
                        port = picked;
                    }
                    if (isShuttingDown()) {
                        throw shuttingDown();
                    }
                    if (stopRequested.get()) {
                        stopRequested.set(false);
                        throw stopRequested();
                    }
                    server = startServer(binary, repoId, quant, port, childWorkingDir(config.homeDir));
                    setIdentity(server);
                    phase = "starting";
                }
                try {
                    Endpoint ep = waitAndMint(binary, repoId, server, status);
                    server.endpoint = ep;
                    phase = "ready";
                    return ep;
                } catch (StartupFailure f) {
                    if (f.preserve && !isShuttingDown()) {
                        LOG.warning("unsloth startup wait timed out but the managed server is still alive; leaving it running for a retry to attach to: " + f.error.getMessage());
                        throw f.error;
                    }
                    Managed failed = server;
                    server = null;
                    phase = null;
                    identity = null;
                    stopRequested.set(false);
                    if (failed.child != null) {
                        killTree(failed.child);
                        try {
                            Thread.sleep(100);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    TailSnapshot snap = failed.output.snapshot();
                    throw formatStartupFailure(repoId, f.error, snap, isShuttingDown());
                }
            } finally {
                state.unlock();
            }
        }

        /**
         * {@code resolve_quant_variant}: best fit from the repo's file sizes,
         * else the CLI default.
         */
        String resolveQuantVariant(String repoId) {
            String cached = quantCache.get(repoId);
            if (cached != null) {
                return cached;
            }
            String selected = null;
            try {
                selected = bestFittingQuant(parseRepoQuantSizes(fetchRepoFileListing(config, repoId)), config.totalMemoryBytes.get());
            } catch (IOException e) {
                LOG.warning("unsloth quant-variant lookup failed; using CLI default: " + repoId + ": " + e.getMessage());
            }
            if (selected != null) {
                LOG.info("selected unsloth quant variant " + selected + " for " + repoId);
                quantCache.put(repoId, selected);
                return selected;
            }
            return defaultQuantVariant(repoId);
        }

        Managed startServer(Path binary, String repoId, String quant,
                            int port, Path cwd) {
            var pb = new ProcessBuilder(argv(List.of(binary.toString(), "run", "--model", repoId + ":" + quant,
                    "--disable-tools", "-p", Integer.toString(port))));
            pb.directory(cwd.toFile());
            pb.redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")));
            pb.environment().put(START_API_KEY_MARKER_ENV, "1");
            Process child;
            try {
                child = pb.start();
            } catch (IOException e) {
                throw new StartError("failed to spawn unsloth server: " + e.getMessage(), false);
            }
            var m = new Managed(child, repoId, port);
            m.quant = quant;
            drain(child.getInputStream(), m.output);
            drain(child.getErrorStream(), m.output);
            LOG.info("spawned managed unsloth server " + repoId + " quant=" + quant + " port=" + port);
            return m;
        }

        Managed tryAdopt(Path binary, String repoId, int port,
                         StatusCallback status) {
            String url = "http://127.0.0.1:" + port + "/v1/models";
            if (classifyProbe(probeStatus(url, null)) != Probe.UP_NOT_READY) {
                return null;
            }
            var m = new Managed(null, repoId, port);
            Endpoint ep;
            try {
                ep = mintEndpoint(binary, repoId, m, status, config.adoptMintTimeout);
            } catch (StartupFailure f) {
                return null;
            }
            if (classifyProbe(probeStatus(url, ep.apiKey())) != Probe.READY) {
                return null;
            }
            m.endpoint = ep;
            return m;
        }

        boolean adoptedStillReady(int port, Endpoint ep) {
            return classifyProbe(probeStatus("http://127.0.0.1:" + port + "/v1/models", ep.apiKey())) == Probe.READY;
        }

        Endpoint waitAndMint(Path binary, String repoId, Managed m,
                             StatusCallback status) {
            String url = "http://127.0.0.1:" + m.port + "/v1/models";
            WaitError up = waitUntil(config.serverUpTimeout, m, () -> classifyProbe(probeStatus(url, null)) != Probe.DOWN);
            if (up != null) {
                throw new StartupFailure(
                        switch (up) {
                            case CHILD_EXITED -> new StartError("unsloth server exited during startup (model " + repoId + ")", false);
                            case TIMED_OUT -> new StartError("unsloth server did not open its HTTP port within " + config.serverUpTimeout.toSeconds() + "s", false);
                            case SHUTTING_DOWN -> shuttingDown();
                            case STOP_REQUESTED -> stopRequested();
                        },
                        false);
            }
            status.accept(Level.INFO, "Unsloth server up; preparing model " + repoId + "…");
            phase = "minting";
            Endpoint ep = mintEndpoint(binary, repoId, m, status, config.mintTimeout);
            phase = "loading";
            var poller = new DownloadProgressPoller(repoId, m.quant);
            long[] last = {System.nanoTime()};
            WaitError ready = waitUntil(config.modelReadyTimeout, m,
                    () -> {
                        String apiKey = ep.apiKey() != null ? ep.apiKey() : m.output.earlyApiKey;
                        boolean emitted = poller.poll(m.port, apiKey, status);
                        if (emitted) {
                            last[0] = System.nanoTime();
                        } else if (!poller.hasProgress() && System.nanoTime() - last[0] >= STATUS_UPDATE_INTERVAL.toNanos()) {
                            last[0] = System.nanoTime();
                            status.accept(Level.INFO, "Downloading/loading model " + repoId + "… (first use may take several minutes)");
                        }
                        return classifyProbe(probeStatus(url, ep.apiKey())) == Probe.READY;
                    });
            if (ready != null) {
                throw switch (ready) {
                    case CHILD_EXITED -> new StartupFailure(new StartError("unsloth server exited while loading model " + repoId, false), false);
                    case TIMED_OUT -> new StartupFailure(
                            new StartError("model " + repoId + " did not become ready within " + config.modelReadyTimeout.toMinutes() + " minutes (download may still be in progress — retry later)", false),
                            true);
                    case SHUTTING_DOWN -> new StartupFailure(shuttingDown(), false);
                    case STOP_REQUESTED -> new StartupFailure(stopRequested(), false);
                };
            }
            return ep;
        }

        /**
         * {@code mint_endpoint}: {@code unsloth start opencode --no-launch
         * --model <repo>} against this port.
         */
        Endpoint mintEndpoint(Path binary, String repoId, Managed m,
                              StatusCallback status, Duration timeout) {
            while (!config.mintLock.tryLock()) {
                if (isShuttingDown()) {
                    throw new StartupFailure(shuttingDown(), false);
                }
                if (stopRequested.get()) {
                    throw new StartupFailure(stopRequested(), false);
                }
                if (!m.isAlive()) {
                    throw new StartupFailure(new StartError("unsloth server exited while waiting to mint opencode auth for model " + repoId, false), false);
                }
                sleep(config.probeInterval);
            }
            try {
                var pb = new ProcessBuilder(argv(List.of(binary.toString(), "start", "opencode", "--no-launch", "--model",
                        repoId)));
                pb.directory(childWorkingDir(config.homeDir).toFile());
                pb.redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")));
                pb.environment().put("UNSLOTH_STUDIO_URL", "http://127.0.0.1:" + m.port);
                Process mint;
                try {
                    mint = pb.start();
                } catch (IOException e) {
                    throw new StartupFailure(new StartError("failed to run unsloth start opencode: " + e.getMessage(), false), false);
                }
                var out = new ByteArrayOutputStream();
                var err = new ByteArrayOutputStream();
                Thread to = Thread.ofVirtual().start(() -> copy(mint.getInputStream(), out));
                Thread te = Thread.ofVirtual().start(() -> copy(mint.getErrorStream(), err));
                long deadline = System.nanoTime() + timeout.toNanos();
                long lastStatus = System.nanoTime();
                while (true) {
                    StartError abort = isShuttingDown()
                            ? shuttingDown()
                            : stopRequested.get()
                                    ? stopRequested()
                                    : !m.isAlive() ? new StartError("unsloth server exited while minting opencode auth for model " + repoId, false) : null;
                    if (abort != null) {
                        killTree(mint);
                        throw new StartupFailure(abort, false);
                    }
                    if (!mint.isAlive()) {
                        break;
                    }
                    if (System.nanoTime() >= deadline) {
                        killTree(mint);
                        throw new StartupFailure(new StartError("unsloth start opencode --no-launch timed out after " + timeout.toSeconds() + "s", false), true);
                    }
                    if (System.nanoTime() - lastStatus >= STATUS_UPDATE_INTERVAL.toNanos()) {
                        lastStatus = System.nanoTime();
                        status.accept(Level.INFO, "Preparing model " + repoId + "… (first use may take several minutes)");
                    }
                    sleep(config.probeInterval.compareTo(Duration.ofMillis(200)) > 0 ? Duration.ofMillis(200) : config.probeInterval);
                }
                join(to);
                join(te);
                if (mint.exitValue() != 0) {
                    String e = err.toString(StandardCharsets.UTF_8).strip();
                    String o = out.toString(StandardCharsets.UTF_8).strip();
                    throw new StartupFailure(new StartError("unsloth start opencode --no-launch failed (exit status: " + mint.exitValue() + "): " + redactKeyMaterial(e.isEmpty() ? o : e), false),
                            false);
                }
            } finally {
                config.mintLock.unlock();
            }
            if (config.homeDir == null) {
                throw new StartupFailure(new StartError("cannot resolve home directory (HOME/USERPROFILE unset) — needed to read the unsloth-generated opencode config", true), false);
            }
            Path path = generatedConfigPath(config.homeDir);
            String body;
            try {
                body = Files.readString(path);
            } catch (IOException e) {
                throw new StartupFailure(new StartError("unsloth start opencode succeeded but generated config is unreadable (" + path + "): " + FileService.ioText(e), false), false);
            }
            try {
                return parseGeneratedConfig(body, repoId);
            } catch (StartError e) {
                throw new StartupFailure(e, false);
            }
        }

        WaitError waitUntil(Duration timeout, Managed m, Supplier<Boolean> check) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                if (isShuttingDown()) {
                    return WaitError.SHUTTING_DOWN;
                }
                if (stopRequested.get()) {
                    return WaitError.STOP_REQUESTED;
                }
                if (!m.isAlive()) {
                    return WaitError.CHILD_EXITED;
                }
                if (check.get()) {
                    return null;
                }
                if (System.nanoTime() + config.probeInterval.toNanos() > deadline) {
                    return WaitError.TIMED_OUT;
                }
                sleep(config.probeInterval);
            }
        }
    }

    private static void copy(InputStream in, ByteArrayOutputStream out) {
        try (in) {
            in.transferTo(out);
        } catch (IOException e) {
            // the child is gone
        }
    }

    private static void join(Thread t) {
        try {
            t.join(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sleep(Duration d) {
        try {
            Thread.sleep(d.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ---- the pool (UnslothServerPool) -----------------------------------------------------------

    /** {@code Load}: one running server's share of the memory budget. */
    record Load(String repoId, long bytes, boolean busy,
                boolean evictable, long lastUsed) {}

    /**
     * {@code plan_evictions}: the servers to stop (with whether each is busy),
     * in stop order.
     */
    static List<Map.Entry<String, Boolean>> planEvictions(Long budget, Long need, List<Load> loads) {
        var order = new ArrayList<Load>();
        for (Load l : loads) {
            if (l.evictable()) {
                order.add(l);
            }
        }
        order.sort(Comparator.comparing(Load::busy).thenComparingLong(Load::lastUsed));
        var plan = new ArrayList<Map.Entry<String, Boolean>>();
        if (budget == null || need == null) {
            for (Load l : order) {
                plan.add(Map.entry(l.repoId(), l.busy()));
            }
            return plan;
        }
        long used = 0;
        for (Load l : loads) {
            used = satAdd(used, l.bytes());
        }
        for (Load l : order) {
            if (satAdd(used, need) <= budget) {
                break;
            }
            used = Math.max(0, used - l.bytes());
            plan.add(Map.entry(l.repoId(), l.busy()));
        }
        return plan;
    }

    private static long satAdd(long a, long b) {
        long r = a + b;
        return r < 0 ? Long.MAX_VALUE : r;
    }

    static final class Entry {
        final Manager manager;
        final int port;
        long lastUsed = System.nanoTime();
        Long idleSince;
        final AtomicInteger inFlight;

        Entry(Manager manager, int port, int inFlight) {
            this.manager = manager;
            this.port = port;
            this.inFlight = new AtomicInteger(inFlight);
        }
    }

    final Config base;
    private final Map<String, Entry> servers = new HashMap<>();
    private final ReentrantLock admission = new ReentrantLock();
    private final Map<String, Object[]> footprints = new HashMap<>();
    private final AtomicBoolean shuttingDown = new AtomicBoolean();

    UnslothServers() {
        this(new Config());
    }

    UnslothServers(Config base) {
        this.base = base;
    }

    boolean isShuttingDown() {
        return shuttingDown.get();
    }

    private record Joined(Manager manager, AtomicInteger inFlight) {}

    private Joined join(String repoId) {
        synchronized (servers) {
            Entry e = servers.get(repoId);
            if (e == null || (e.inFlight.get() == 0 && !e.manager.hasLiveServer())) {
                return null;
            }
            e.lastUsed = System.nanoTime();
            e.idleSince = null;
            e.inFlight.incrementAndGet();
            return new Joined(e.manager, e.inFlight);
        }
    }

    private boolean isUp(String repoId) {
        Entry e;
        synchronized (servers) {
            e = servers.get(repoId);
        }
        if (e == null) {
            return false;
        }
        return e.inFlight.get() > 0 || e.manager.statusSnapshot() != null;
    }

    private Long budget() {
        Long total = base.totalMemoryBytes.get();
        return total == null ? null : ramBudgetBytes(total);
    }

    /**
     * {@code footprint}: the expected bytes of a model; an unknown size is kept
     * for 5 minutes.
     */
    Long footprint(String repoId) {
        synchronized (footprints) {
            Object[] known = footprints.get(repoId);
            if (known != null && (known[0] != null || System.nanoTime() - (Long) known[1] < UNKNOWN_FOOTPRINT_TTL.toNanos())) {
                return (Long) known[0];
            }
        }
        Long bytes = lookupFootprint(repoId);
        synchronized (footprints) {
            footprints.put(repoId, new Object[] {bytes, System.nanoTime()});
        }
        return bytes;
    }

    private Long lookupFootprint(String repoId) {
        try {
            var sizes = parseRepoQuantSizes(fetchRepoFileListing(base, repoId));
            String quant = bestFittingQuant(sizes, base.totalMemoryBytes.get());
            Long size = quant == null ? null : sizes.get(quant);
            return size == null
                    ? null
                    : (size > Long.MAX_VALUE / FOOTPRINT_FACTOR ? Long.MAX_VALUE : size * FOOTPRINT_FACTOR);
        } catch (IOException e) {
            return null;
        }
    }

    private Long knownFootprint(String repoId) {
        synchronized (footprints) {
            Object[] known = footprints.get(repoId);
            return known == null ? null : (Long) known[0];
        }
    }

    private List<Load> loads(String repoId, Map<String, Integer> attached) {
        var entries = new ArrayList<Map.Entry<String, Entry>>();
        synchronized (servers) {
            for (var e : servers.entrySet()) {
                if (!e.getKey().equals(repoId)) {
                    entries.add(Map.entry(e.getKey(), e.getValue()));
                }
            }
        }
        var loads = new ArrayList<Load>();
        for (var e : entries) {
            String repo = e.getKey();
            Entry entry = e.getValue();
            Long known = knownFootprint(repo);
            long expected = known == null ? 0 : known;
            boolean hasAgents = attached.getOrDefault(repo, 0) > 0;
            ServerStatus status = entry.manager.statusSnapshot();
            if (status == null) {
                if (entry.inFlight.get() > 0) {
                    loads.add(new Load(repo, expected, true, true, entry.lastUsed));
                } else {
                    forgetIfIdle(repo, entry.manager);
                }
            } else if (status.pid() == null) {
                loads.add(new Load(repo, expected, true, false, entry.lastUsed));
            } else {
                loads.add(new Load(repo, Math.max(status.memoryBytes(), expected),
                        !"ready".equals(status.phase()) || hasAgents, true, entry.lastUsed));
            }
        }
        return loads;
    }

    private void forgetIfIdle(String repoId, Manager manager) {
        synchronized (servers) {
            Entry e = servers.get(repoId);
            if (e != null && e.manager == manager && e.inFlight.get() == 0) {
                servers.remove(repoId);
            }
        }
    }

    /**
     * {@code plan_for}: models with attached agents that starting {@code
     * repoId} would stop.
     */
    List<String> planFor(String repoId, Map<String, Integer> attached) {
        if (isUp(repoId)) {
            return List.of();
        }
        var loads = loads(repoId, attached);
        if (loads.isEmpty()) {
            return List.of();
        }
        var out = new ArrayList<String>();
        for (var e : planEvictions(budget(), footprint(repoId), loads)) {
            if (attached.getOrDefault(e.getKey(), 0) > 0) {
                out.add(e.getKey());
            }
        }
        return out;
    }

    /**
     * {@code ensure_endpoint}: a server for {@code repoId}, started (making
     * room) when needed.
     */
    Endpoint ensureEndpoint(String repoId, String cliOverride, Map<String, Integer> attached,
                            StatusCallback status) {
        if (isShuttingDown()) {
            throw shuttingDown();
        }
        Joined joined = join(repoId);
        if (joined == null) {
            joined = admit(repoId, attached, status);
        }
        Endpoint result;
        try {
            result = joined.manager().ensureEndpoint(repoId, cliOverride, 0, status);
        } catch (StartError e) {
            joined.inFlight().decrementAndGet();
            if (!joined.manager().hasLiveServer()) {
                forgetIfIdle(repoId, joined.manager());
            }
            if (joined.manager().isShuttingDown() && !isShuttingDown() && isShuttingDownAbort(e)) {
                throw serverStopped();
            }
            throw e;
        }
        joined.inFlight().decrementAndGet();
        return result;
    }

    private Joined admit(String repoId, Map<String, Integer> attached, StatusCallback status) {
        Long need = footprint(repoId);
        admission.lock();
        try {
            if (isShuttingDown()) {
                throw shuttingDown();
            }
            Joined joined = join(repoId);
            if (joined != null) {
                return joined;
            }
            Manager dead;
            synchronized (servers) {
                Entry e = servers.get(repoId);
                dead = e == null ? null : e.manager;
            }
            if (dead != null) {
                forgetIfIdle(repoId, dead);
            }
            for (var plan : planEvictions(budget(), need, loads(repoId, attached))) {
                String repo = plan.getKey();
                int agents = attached.getOrDefault(repo, 0);
                if (plan.getValue() && agents > 0) {
                    status.accept(Level.WARNING, "Starting Unsloth model "
                            + repoId
                            + " needs memory, so the server for "
                            + repo
                            + " stops — "
                            + agents
                            + " live agent session"
                            + (agents == 1 ? "" : "s")
                            + " on "
                            + repo
                            + " will lose the loaded model");
                }
                Entry removed;
                synchronized (servers) {
                    removed = servers.remove(repo);
                }
                if (removed != null) {
                    LOG.info("stopping unsloth server " + repo + " to make room for " + repoId);
                    removed.manager.shutdown();
                }
            }
            int port = nextPort();
            var manager = new Manager(base.withPort(port));
            var entry = new Entry(manager, port, 1);
            synchronized (servers) {
                if (isShuttingDown()) {
                    throw shuttingDown();
                }
                servers.put(repoId, entry);
            }
            return new Joined(manager, entry.inFlight);
        } finally {
            admission.unlock();
        }
    }

    private int nextPort() {
        int configured = base.port;
        boolean taken;
        synchronized (servers) {
            taken = servers.values()
                           .stream()
                           .anyMatch(e -> e.port == configured);
        }
        if (!taken) {
            return configured;
        }
        Integer picked = base.pickFreePort.get();
        return picked == null ? configured : picked;
    }

    /** Every running server, most recently used first. */
    List<ServerStatus> statuses() {
        var entries = new ArrayList<Entry>();
        synchronized (servers) {
            entries.addAll(servers.values());
        }
        entries.sort(Comparator.comparingLong((Entry e) -> e.lastUsed)
                .reversed());
        var out = new ArrayList<ServerStatus>();
        for (Entry e : entries) {
            ServerStatus s = e.manager.statusSnapshot();
            if (s != null) {
                out.add(s);
            }
        }
        return out;
    }

    boolean stopAll() {
        admission.lock();
        try {
            var entries = drain();
            boolean stopped = false;
            for (Entry e : entries) {
                stopped |= e.inFlight.get() > 0 || e.manager.statusSnapshot() != null;
            }
            shutDownAll(entries);
            return stopped;
        } finally {
            admission.unlock();
        }
    }

    boolean stopModel(String repoId) {
        admission.lock();
        try {
            Entry e;
            synchronized (servers) {
                e = servers.remove(repoId);
            }
            if (e == null) {
                return false;
            }
            boolean stopped = e.inFlight.get() > 0 || e.manager.statusSnapshot() != null;
            shutDownAll(List.of(e));
            return stopped;
        } finally {
            admission.unlock();
        }
    }

    /**
     * {@code reap_idle}: stop daemon-started ready servers no agent or start
     * used for {@code after}.
     */
    List<String> reapIdle(Map<String, Integer> attached, long nowNanos, Duration after) {
        if (isShuttingDown()) {
            return List.of();
        }
        boolean anyExpired;
        synchronized (servers) {
            var it = servers.entrySet().iterator();
            while (it.hasNext()) {
                var e = it.next();
                Entry entry = e.getValue();
                boolean busy = entry.inFlight.get() > 0;
                Boolean state = entry.manager.ownedAndReady();
                if (state == null && !busy) {
                    it.remove();
                    continue;
                }
                boolean unused = attached.getOrDefault(e.getKey(), 0) == 0;
                if (busy || !unused || !Boolean.TRUE.equals(state)) {
                    entry.idleSince = null;
                } else if (entry.idleSince == null) {
                    entry.idleSince = nowNanos;
                }
            }
            anyExpired = servers.values()
                                .stream()
                                .anyMatch(e -> expired(e, nowNanos, after));
        }
        if (!anyExpired) {
            return List.of();
        }
        admission.lock();
        try {
            if (isShuttingDown()) {
                return List.of();
            }
            var stopped = new LinkedHashMap<String, Entry>();
            synchronized (servers) {
                for (var e : List.copyOf(servers.entrySet())) {
                    if (expired(e.getValue(), nowNanos, after)) {
                        stopped.put(e.getKey(), servers.remove(e.getKey()));
                    }
                }
            }
            stopped.keySet().forEach(r -> LOG.info("stopping idle managed unsloth server " + r));
            shutDownAll(List.copyOf(stopped.values()));
            return List.copyOf(stopped.keySet());
        } finally {
            admission.unlock();
        }
    }

    private static boolean expired(Entry e, long now, Duration after) {
        return e.inFlight.get() == 0 && e.idleSince != null && now - e.idleSince >= after.toNanos();
    }

    /** Stop every server for good (daemon shutdown). */
    void shutdown() {
        shuttingDown.set(true);
        synchronized (servers) {
            servers.values().forEach(e -> e.manager.requestShutdown());
        }
        admission.lock();
        try {
            shutDownAll(drain());
        } finally {
            admission.unlock();
        }
    }

    private List<Entry> drain() {
        synchronized (servers) {
            var out = new ArrayList<>(servers.values());
            servers.clear();
            return out;
        }
    }

    private static void shutDownAll(List<Entry> entries) {
        entries.forEach(e -> e.manager.requestShutdown());
        entries.forEach(e -> e.manager.shutdown());
    }

    /** Test seam: a model's known footprint. */
    void seedFootprint(String repoId, long bytes) {
        synchronized (footprints) {
            footprints.put(repoId, new Object[] {bytes, System.nanoTime()});
        }
    }
}
