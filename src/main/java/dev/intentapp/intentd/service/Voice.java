package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * {@code voice.transcribe} and {@code voice.getWorkspaceVocabulary}
 * ({@code voice_ops.rs}, {@code intent-voice}): the audio goes to
 * ElevenLabs Scribe v2, OpenAI transcription or a fal.ai hosted model
 * ({@code providers/fal.rs}) with the user's
 * {@code voice.vocabulary}, the workspace's derived vocabulary and the
 * request's keyterms as biasing. Keys come from the secrets store, else
 * {@code ELEVENLABS_API_KEY} / {@code OPENAI_API_KEY} / {@code FAL_KEY}.
 *
 * <p>Java-only test seam: {@code INTENTD_TEST_VOICE_API_URL} (https, or
 * http on loopback) replaces every provider's API base, so tests never reach
 * a real provider.
 */
final class Voice {
    static final int MAX_AUDIO_BYTES = 25 * 1024 * 1024;
    static final String TEST_API_URL_ENV = "INTENTD_TEST_VOICE_API_URL";
    static final List<String> PROVIDERS = List.of("elevenlabs", "openai", "fal", "whisper");
    static final String FAL_SCRIBE_V2 = "fal-ai/elevenlabs/speech-to-text/scribe-v2";
    static final String FAL_COHERE = "fal-ai/cohere-transcribe";
    static final String FAL_SCRIBE_V1 = "fal-ai/elevenlabs/speech-to-text";
    static final String FAL_CANARY = "fal-ai/speech-to-text";
    static final String FAL_CANARY_TURBO = "fal-ai/speech-to-text/turbo";
    static final String FAL_WIZPER = "fal-ai/wizper";

    /** {@code providers::fal::MODELS}: the {@code voice.fal.model} values. */
    static final List<String> FAL_MODELS = List.of(FAL_SCRIBE_V2, FAL_COHERE, FAL_SCRIBE_V1, FAL_CANARY, FAL_CANARY_TURBO, FAL_WIZPER);

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(30))
            .build();

    private final Store store;
    private final SecretStore secrets;
    private final SettingsService settings;

    Voice(Store store, SecretStore secrets, SettingsService settings) {
        this.store = store;
        this.secrets = secrets;
        this.settings = settings;
    }

    /**
     * {@code require_local_whisper}: local Whisper runs only where hello
     * advertises {@code localWhisper}. An orchestrator refuses; this daemon
     * matches an intentd built without the engine ({@code local-whisper}
     * feature off), so everything else is the unsupported error.
     */
    static void requireLocalWhisper() {
        if (DaemonMode.orchestrator()) {
            throw DaemonMode.refusal("local Whisper is off: this backend does not run voice models");
        }
        throw RpcException.internal("voice provider unsupported: this daemon was built without local Whisper");
    }

    private static void requireModelParam(Params p) {
        if (!(p.raw().get("model") instanceof String)) {
            throw RpcException.invalidParams("Missing required parameter: model");
        }
    }

    void register(Router router) {
        router.register("voice.transcribe", (p, c) -> transcribe(p));
        // voice.whisperModels.* (intentd 639bd657d) as a build without the engine answers them.
        router.register("voice.whisperModels.list",
                (p, c) -> {
                    requireLocalWhisper();
                    return null;
                });
        router.register("voice.whisperModels.download",
                (p, c) -> {
                    requireModelParam(p);
                    requireLocalWhisper();
                    return null;
                });
        router.register("voice.whisperModels.delete",
                (p, c) -> {
                    requireModelParam(p);
                    requireLocalWhisper();
                    return null;
                });
        router.register(
                "voice.getWorkspaceVocabulary",
                (p, c) -> {
                    if (!(p.raw().get("workspaceId") instanceof String ws) || ws.isEmpty()) {
                        throw RpcException.invalidParams("Missing required parameter: workspaceId");
                    }
                    if (store.tx(db -> store.findWorkspace(db, ws)).isEmpty()) {
                        throw RpcException.notFound("Workspace not found");
                    }
                    var out = new LinkedHashMap<String, Object>();
                    out.put("terms", workspaceTerms(ws, maxTerms()));
                    return out;
                });
    }

    /** {@code settings_service().get(path).value}: registry or store setting. */
    private Object setting(String path) {
        if (settings == null) {
            return null;
        }
        try {
            return settings.get(path).get("value");
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code parse_max_terms_value}. */
    int maxTerms() {
        Object v = setting("voice.workspaceVocabulary.maxTerms");
        if (v instanceof Number n) {
            double d = n.doubleValue();
            if (Double.isFinite(d) && d >= 0) {
                return d >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) d;
            }
        }
        return VoiceVocabulary.DEFAULT_MAX_TERMS;
    }

    /** {@code vocabulary_with_max_terms}: README/AGENTS files, then the spec. */
    List<String> workspaceTerms(String workspaceId, int maxTerms) {
        if (maxTerms == 0) {
            return List.of();
        }
        var w = store.tx(db -> store.findWorkspace(db, workspaceId));
        Path root = w.map(GitService::worktreePath).orElse(null);
        var spec = store.tx(db -> store.findNote(db, workspaceId, "spec"));
        var sources = new ArrayList<String>(root == null ? List.of() : VoiceVocabulary.sources(root));
        spec.ifPresent(n -> sources.add(n.content()));
        return VoiceVocabulary.extract(sources, maxTerms);
    }

    private static RpcException bad(String message) {
        return RpcException.invalidParams(message);
    }

    private record Parsed(
            byte[] audio,
            String mimeType,
            String language,
            String provider,
            String prompt,
            List<String> keyterms,
            String workspaceId) {}

    /** {@code parse_request}. */
    private static Parsed parse(Map<String, Object> params) {
        if (!(params.get("audio") instanceof String b64) || SkillService.rustTrim(b64).isEmpty()) {
            throw bad("Missing required parameter: audio (base64)");
        }
        if (b64.length() > MAX_AUDIO_BYTES / 3 * 4 + 4) {
            throw bad("audio exceeds the 25 MB limit");
        }
        byte[] audio;
        try {
            audio = AssetService.decodeStandard(SkillService.rustTrim(b64));
        } catch (IllegalArgumentException e) {
            throw bad("audio is not valid base64: " + e.getMessage());
        }
        if (audio.length == 0) {
            throw bad("audio decoded to zero bytes");
        }
        if (audio.length > MAX_AUDIO_BYTES) {
            throw bad("audio exceeds the 25 MB limit");
        }
        String mime = params.get("mimeType") instanceof String s && !SkillService.rustTrim(s).isEmpty()
                ? s
                : "audio/webm";
        String language = params.get("language") instanceof String s && !SkillService.rustTrim(s).isEmpty()
                ? s
                : null;
        String provider = null;
        if (params.get("provider") instanceof String s) {
            if (!PROVIDERS.contains(s)) {
                throw bad("provider must be one of: elevenlabs, openai, fal, whisper");
            }
            provider = s;
        }
        String workspaceId = null;
        Object ws = params.get("workspaceId");
        if (ws instanceof String s) {
            String t = SkillService.rustTrim(s);
            workspaceId = t.isEmpty() ? null : t;
        } else if (ws != null) {
            throw bad("workspaceId must be a string");
        }
        Map<?, ?> ctx = params.get("context") instanceof Map<?, ?> m ? m : null;
        String prompt = ctx != null && ctx.get("prompt") instanceof String s && !SkillService.rustTrim(s).isEmpty()
                ? s
                : null;
        var keyterms = new ArrayList<String>();
        Object kt = ctx == null ? null : ctx.get("keyterms");
        if (kt instanceof List<?> items) {
            for (Object o : items) {
                if (!(o instanceof String s)) {
                    throw bad("context.keyterms must be an array of strings");
                }
                keyterms.add(s);
            }
        } else if (kt != null) {
            throw bad("context.keyterms must be an array of strings");
        }
        return new Parsed(audio, mime, language, provider, prompt, keyterms,
                workspaceId);
    }

    private Map<String, Object> transcribe(Params p) {
        if (!(p.raw().get("audio") instanceof String)) {
            throw bad("Missing required parameter: audio");
        }
        Parsed parsed = parse(p.raw());
        String provider = parsed.provider != null
                ? parsed.provider
                : setting("voice.provider") instanceof String s && PROVIDERS.contains(s)
                        ? s
                        : "elevenlabs";
        var vocabulary = new ArrayList<String>();
        if (setting("voice.vocabulary") instanceof List<?> items) {
            for (Object o : items) {
                if (o instanceof String s) {
                    vocabulary.add(s);
                }
            }
        }
        String modelPath = switch (provider) {
            case "openai" -> "voice.openai.model";
            case "fal" -> "voice.fal.model";
            default -> null;
        };
        String model = modelPath != null && setting(modelPath) instanceof String s
                ? s
                : null;
        String language = parsed.language != null && !SkillService.rustTrim(parsed.language).isEmpty()
                ? SkillService.rustTrim(parsed.language)
                : setting("voice.language") instanceof String s && !SkillService.rustTrim(s).isEmpty()
                        ? SkillService.rustTrim(s)
                        : null;
        List<String> wsTerms = parsed.workspaceId == null ? List.of() : workspaceTerms(parsed.workspaceId, maxTerms());
        if (provider.equals("whisper")) {
            // Local Whisper needs the in-process whisper.cpp engine, which this daemon does not have.
            requireLocalWhisper();
        }
        String key = apiKey(provider);
        var biased = new ArrayList<String>(vocabulary);
        biased.addAll(wsTerms);
        var merged = VoiceVocabulary.mergeKeyterms(biased, parsed.keyterms);
        String prompt = VoiceVocabulary.composePrompt(merged, parsed.prompt);
        var keyterms = VoiceVocabulary.sanitizeKeyterms(merged);
        Map<String, Object> transcript;
        try {
            transcript = switch (provider) {
                        case "openai" -> openai(key, model, parsed, language, prompt);
                        case "fal" -> fal(key, model, parsed, language, keyterms);
                        default -> elevenlabs(key, parsed, language, keyterms);
                    };
        } catch (VoiceError e) {
            throw RpcException.internal(e.getMessage());
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("text", transcript.get("text"));
        out.put("provider", provider);
        out.put("durationMs", transcript.get("durationMs"));
        return out;
    }

    /** {@code token::resolve}: the secrets store, then the environment. */
    private String apiKey(String provider) {
        String account = "voice." + provider + ".apiKey";
        String env = switch (provider) {
            case "openai" -> "OPENAI_API_KEY";
            case "fal" -> "FAL_KEY";
            default -> "ELEVENLABS_API_KEY";
        };
        String stored = secrets.load(account);
        if (stored != null && !SkillService.rustTrim(stored).isEmpty()) {
            return SkillService.rustTrim(stored);
        }
        String e = System.getenv(env);
        if (e != null && !SkillService.rustTrim(e).isEmpty()) {
            return SkillService.rustTrim(e);
        }
        String detail = "voice not configured: voice: no API key found for "
                + provider
                + " (set "
                + account
                + " or "
                + env
                + ")";
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "voice-no-api-key");
        data.put("detail", detail);
        throw new RpcException(RpcException.INTERNAL, "Internal error", data);
    }

    static final class VoiceError extends RuntimeException {
        final boolean modelUnavailable;

        VoiceError(String message, boolean modelUnavailable) {
            super(message);
            this.modelUnavailable = modelUnavailable;
        }
    }

    private static String base(String fallback) {
        String seam = System.getenv(TEST_API_URL_ENV);
        if (seam != null && GitHub.safeBase(seam)) {
            return seam.replaceAll("/+$", "");
        }
        return fallback;
    }

    /** {@code file_name_for}. */
    static String fileName(String mime) {
        String m = SkillService.rustTrim(mime.split(";", -1)[0]);
        String ext = switch (m) {
            case "audio/wav", "audio/x-wav", "audio/wave" -> "wav";
            case "audio/mpeg", "audio/mp3" -> "mp3";
            case "audio/mp4", "audio/m4a", "audio/x-m4a" -> "m4a";
            case "audio/ogg" -> "ogg";
            case "audio/flac" -> "flac";
            default -> "webm";
        };
        return "audio." + ext;
    }

    /** A multipart/form-data body: the audio file part, then text parts. */
    private static final class Form {
        final String boundary = "intentd-" + UUID.randomUUID();
        final ByteArrayOutputStream out = new ByteArrayOutputStream();

        void file(String name, String fileName, String mime,
                  byte[] data) {
            write("--"
                    + boundary
                    + "\r\nContent-Disposition: form-data; name=\""
                    + name
                    + "\"; filename=\""
                    + fileName
                    + "\"\r\nContent-Type: "
                    + mime
                    + "\r\n\r\n");
            out.writeBytes(data);
            write("\r\n");
        }

        void text(String name, String value) {
            write("--"
                    + boundary
                    + "\r\nContent-Disposition: form-data; name=\""
                    + name
                    + "\"\r\n\r\n"
                    + value
                    + "\r\n");
        }

        byte[] finish() {
            write("--" + boundary + "--\r\n");
            return out.toByteArray();
        }

        private void write(String s) {
            out.writeBytes(s.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void checkMime(String mime) {
        String essence = SkillService.rustTrim(mime.split(";", -1)[0]);
        int slash = essence.indexOf('/');
        if (slash <= 0
                || slash == essence.length() - 1
                || essence.indexOf('/', slash + 1) >= 0
                || !essence.chars().allMatch(c ->
                        c > 32 && c < 127 && "()<>@,;:\\\"[]?={}".indexOf(c) < 0
                                || c == '/')) {
            throw new VoiceError("voice configuration error: invalid mime type: " + mime, false);
        }
    }

    private static HttpResponse<byte[]> post(String url, Map<String, String> headers, Form form) {
        try {
            byte[] body = form.finish();
            var b = HttpRequest.newBuilder(URI.create(url))
                    .header("Content-Type", "multipart/form-data; boundary=" + form.boundary)
                    .POST(BodyPublishers.ofByteArray(body));
            headers.forEach(b::header);
            return CLIENT.send(b.build(), BodyHandlers.ofByteArray());
        } catch (IOException e) {
            throw new VoiceError("voice api error: error sending request for url (" + url + ")", false);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VoiceError("voice api error: interrupted", false);
        }
    }

    private static String reason(int status) {
        return switch (status) {
            case 400 -> "400 Bad Request";
            case 401 -> "401 Unauthorized";
            case 403 -> "403 Forbidden";
            case 404 -> "404 Not Found";
            case 413 -> "413 Payload Too Large";
            case 422 -> "422 Unprocessable Entity";
            case 429 -> "429 Too Many Requests";
            case 500 -> "500 Internal Server Error";
            case 502 -> "502 Bad Gateway";
            case 503 -> "503 Service Unavailable";
            default -> Integer.toString(status);
        };
    }

    private static Map<?, ?> json(HttpResponse<byte[]> r) {
        try {
            if (Json.parse(new String(r.body(), StandardCharsets.UTF_8)) instanceof Map<?, ?> m) {
                return m;
            }
            throw new VoiceError("voice decode error: invalid type: expected a JSON object", false);
        } catch (VoiceError e) {
            throw e;
        } catch (RuntimeException e) {
            throw new VoiceError("voice decode error: error decoding response body", false);
        }
    }

    private static Long millis(Object secs) {
        if (!(secs instanceof Number n)) {
            return null;
        }
        double ms = n.doubleValue() * 1000.0;
        if (Double.isNaN(ms) || ms <= 0) {
            return 0L;
        }
        return ms >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) ms;
    }

    private static Map<String, Object> elevenlabs(String key, Parsed p, String language,
            List<String> keyterms) {
        checkMime(p.mimeType);
        var form = new Form();
        form.file("file", fileName(p.mimeType), p.mimeType, p.audio);
        form.text("model_id", "scribe_v2");
        if (language != null) {
            form.text("language_code", language);
        }
        for (String t : keyterms) {
            form.text("keyterms", t);
        }
        var r = post(base("https://api.elevenlabs.io") + "/v1/speech-to-text",
                Map.of("xi-api-key", key), form);
        if (r.statusCode() < 200 || r.statusCode() >= 300) {
            String detail = new String(r.body(), StandardCharsets.UTF_8)
                    .codePoints()
                    .limit(300)
                    .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                    .toString();
            String msg = "elevenlabs returned " + reason(r.statusCode()) + ": " + detail;
            throw new VoiceError(
                    switch (r.statusCode()) {
                        case 401, 403 -> "voice auth error: " + msg;
                        case 429 -> "voice rate limited: " + msg;
                        default -> "voice api error: " + msg;
                    },
                    false);
        }
        Map<?, ?> body = json(r);
        if (!(body.get("text") instanceof String text)) {
            throw new VoiceError("voice decode error: elevenlabs response missing 'text'", false);
        }
        Long ms = null;
        if (body.get("words") instanceof List<?> words && !words.isEmpty() && words.getLast() instanceof Map<?, ?> w) {
            ms = millis(w.get("end"));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("text", text);
        out.put("durationMs", ms);
        return out;
    }

    private static Map<String, Object> openaiAttempt(String key, String model, Parsed p,
            String language, String prompt) {
        checkMime(p.mimeType);
        var form = new Form();
        form.file("file", fileName(p.mimeType), p.mimeType, p.audio);
        form.text("model", model);
        form.text("response_format", "json");
        if (language != null) {
            form.text("language", language);
        }
        if (prompt != null) {
            form.text("prompt", prompt);
        }
        var r = post(base("https://api.openai.com") + "/v1/audio/transcriptions",
                Map.of("Authorization", "Bearer " + key), form);
        if (r.statusCode() < 200 || r.statusCode() >= 300) {
            String detail = new String(r.body(), StandardCharsets.UTF_8)
                    .codePoints()
                    .limit(300)
                    .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                    .toString();
            String msg = "openai returned " + reason(r.statusCode()) + ": " + detail;
            throw switch (r.statusCode()) {
                case 401, 403 -> new VoiceError("voice auth error: " + msg, false);
                case 429 -> new VoiceError("voice rate limited: " + msg, false);
                case 404 -> new VoiceError("voice model unavailable: " + msg, true);
                default -> new VoiceError("voice api error: " + msg, false);
            };
        }
        Map<?, ?> body = json(r);
        if (!(body.get("text") instanceof String text)) {
            throw new VoiceError("voice decode error: openai response missing 'text'", false);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("text", text);
        out.put("durationMs", millis(body.get("duration")));
        return out;
    }

    private static Map<String, Object> openai(String key, String configuredModel, Parsed p,
            String language, String prompt) {
        String model = configuredModel != null && !SkillService.rustTrim(configuredModel).isEmpty()
                ? SkillService.rustTrim(configuredModel)
                : "gpt-4o-transcribe";
        try {
            return openaiAttempt(key, model, p, language, prompt);
        } catch (VoiceError e) {
            if (e.modelUnavailable && !model.equals("whisper-1")) {
                return openaiAttempt(key, "whisper-1", p, language, prompt);
            }
            throw e;
        }
    }

    /**
     * {@code FalEngine::transcribe}: one JSON POST of the audio as a data
     * URL to {@code <base>/<model>} with {@code Authorization: Key <key>}.
     * Scribe models take {@code language_code} (and v2 the keyterms); Wizper
     * always sends {@code language}, null keeping its auto-detection; Cohere
     * sends it only when set; Canary answers {@code output} and refuses a
     * partial transcript.
     */
    private static Map<String, Object> fal(String key, String configuredModel, Parsed p,
            String language, List<String> keyterms) {
        String model = configuredModel == null ? FAL_SCRIBE_V2 : configuredModel;
        if (!FAL_MODELS.contains(model)) {
            throw new VoiceError("voice configuration error: unsupported fal.ai dictation model", false);
        }
        if (!key.chars().allMatch(c -> c == '\t' || c >= 32 && c != 127)) {
            throw new VoiceError("voice configuration error: invalid fal.ai API key", false);
        }
        var input = new LinkedHashMap<String, Object>();
        input.put("audio_url", "data:" + p.mimeType + ";base64," + Base64.getEncoder().encodeToString(p.audio));
        if (model.equals(FAL_SCRIBE_V1) || model.equals(FAL_SCRIBE_V2)) {
            input.put("tag_audio_events", false);
            input.put("diarize", false);
            if (language != null) {
                input.put("language_code", language);
            }
            if (model.equals(FAL_SCRIBE_V2) && !keyterms.isEmpty()) {
                input.put("keyterms", keyterms);
            }
        } else if (model.equals(FAL_WIZPER)) {
            input.put("language", language);
        } else if (model.equals(FAL_COHERE) && language != null) {
            input.put("language", language);
        }
        String url = base("https://fal.run") + "/" + model;
        HttpResponse<byte[]> r;
        try {
            var req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(60))
                    .header("Authorization", "Key " + key)
                    .header("Content-Type", "application/json")
                    .POST(BodyPublishers.ofString(Json.write(input)))
                    .build();
            r = CLIENT.send(req, BodyHandlers.ofByteArray());
        } catch (IllegalArgumentException e) {
            throw new VoiceError("voice configuration error: invalid fal.ai API key", false);
        } catch (IOException e) {
            throw new VoiceError("voice api error: error sending request for url (" + url + ")", false);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VoiceError("voice api error: interrupted", false);
        }
        int status = r.statusCode();
        if (status < 200 || status >= 300) {
            String msg = "fal.ai returned " + reason(status);
            throw switch (status) {
                case 401, 403 -> new VoiceError("voice auth error: " + msg, false);
                case 404 -> new VoiceError("voice model unavailable: " + msg, true);
                case 429 -> new VoiceError("voice rate limited: " + msg, false);
                default -> new VoiceError("voice api error: " + msg, false);
            };
        }
        boolean canary = model.equals(FAL_CANARY) || model.equals(FAL_CANARY_TURBO);
        Map<?, ?> body;
        try {
            body = json(r);
        } catch (VoiceError e) {
            body = Map.of();
        }
        String text;
        if (canary) {
            if (!(body.get("output") instanceof String out) || body.containsKey("partial") && !(body.get("partial") instanceof Boolean)) {
                throw new VoiceError("voice decode error: invalid Canary transcription response", false);
            }
            if (Boolean.TRUE.equals(body.get("partial"))) {
                throw new VoiceError("voice decode error: Canary returned a partial transcript", false);
            }
            text = out;
        } else {
            if (!(body.get("text") instanceof String t)) {
                throw new VoiceError("voice decode error: invalid fal.ai transcription response", false);
            }
            text = t;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("text", text);
        out.put("durationMs", null);
        return out;
    }
}
