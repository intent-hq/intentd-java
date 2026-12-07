package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Predicate;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * {@code input.autocomplete} ({@code autocomplete_ops.rs}): composer ghost
 * text from an OpenAI-compatible gateway (Kilo Gateway or OpenRouter). Every
 * upstream or configuration failure answers {@code {completion: ""}}; keys
 * go into the Authorization header only.
 */
final class Autocomplete {
    static final int MAX_TEXT_CHARS = 2000;
    static final int MAX_CONTEXT_CHARS = 4000;
    static final int MAX_COMPLETION_CHARS = 200;
    static final int MAX_RESPONSE_BYTES = 64 * 1024;
    static final String KILO_URL = "https://api.kilo.ai/api/gateway/chat/completions";
    static final String OPENROUTER_URL = "https://openrouter.ai/api/v1/chat/completions";
    static final Duration UPSTREAM_TIMEOUT = Duration.ofSeconds(4);
    static final String SYSTEM_PROMPT = "You autocomplete the user's next chat message in a coding assistant app. You see the recent conversation (with suggested prompts) and the text the user has typed so far. Reply with ONLY the text that continues the user's message, without repeating what they typed. If the typed text ends in the middle of a word, start with the rest of that word. If it ends with a complete word, start your reply with a single space. Finish at most the current sentence (under 20 words). If unsure, reply with nothing.";

    /**
     * Test seam (intentd injects {@code AutocompleteUpstream}): one URL for
     * both services.
     */
    static final String TEST_URL_ENV = "INTENTD_TEST_AUTOCOMPLETE_URL";

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(UPSTREAM_TIMEOUT)
            .build();

    private final SettingsService settings;
    private final SecretStore secrets;

    Autocomplete(SettingsService settings, SecretStore secrets) {
        this.settings = settings;
        this.secrets = secrets;
    }

    record Params(String text, String context) {}

    /** {@code parse_params}. */
    static Params parseParams(Map<String, Object> p) {
        String text = required(p, "text");
        String context = required(p, "context");
        int textLen = text.codePointCount(0, text.length());
        if (textLen == 0 || textLen > MAX_TEXT_CHARS) {
            throw RpcException.invalidParams("text must be 1 to " + MAX_TEXT_CHARS + " characters, got " + textLen);
        }
        int contextLen = context.codePointCount(0, context.length());
        if (contextLen > MAX_CONTEXT_CHARS) {
            throw RpcException.invalidParams("context must be at most " + MAX_CONTEXT_CHARS + " characters, got " + contextLen);
        }
        return new Params(text, context);
    }

    private static String required(Map<String, Object> p, String name) {
        Object v = p.get(name);
        if (v instanceof String s) {
            return s;
        }
        if (v != null || p.containsKey(name)) {
            throw RpcException.invalidParams(name + " must be a string");
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /**
     * {@code resolve_model_id}: Kilo without a key uses the free tier;
     * OpenRouter needs a key.
     */
    static String resolveModelId(String service, String model, boolean hasKey) {
        String base = "particle-ai/particle-1".equals(model) ? "particle-ai/particle-1" : "nvidia/nemotron-3.5-lightning";
        boolean openrouter = "openrouter".equals(service);
        if (hasKey) {
            return base;
        }
        return openrouter ? null : base + ":free";
    }

    static Map<String, Object> buildBody(String modelId, Params p) {
        var system = new LinkedHashMap<String, Object>();
        system.put("role", "system");
        system.put("content", SYSTEM_PROMPT);
        var user = new LinkedHashMap<String, Object>();
        user.put("role", "user");
        user.put("content", "<conversation>\n"
                + p.context()
                + "\n</conversation>\n<typed>"
                + p.text()
                + "</typed>");
        var reasoning = new LinkedHashMap<String, Object>();
        reasoning.put("enabled", false);
        var body = new LinkedHashMap<String, Object>();
        body.put("model", modelId);
        body.put("max_tokens", 40L);
        body.put("temperature", 0.2);
        body.put("stop", List.of("\n"));
        body.put("reasoning", reasoning);
        body.put("messages", List.of(system, user));
        return body;
    }

    /** {@code input_autocomplete}: the completion, or "" on any soft failure. */
    Map<String, Object> complete(Map<String, Object> raw) {
        var parsed = parseParams(raw);
        var out = new LinkedHashMap<String, Object>();
        out.put("completion", completion(parsed));
        return out;
    }

    private String completion(Params parsed) {
        if (!Boolean.TRUE.equals(settings.effective("autocomplete.enabled"))) {
            return "";
        }
        String service = "openrouter".equals(settings.effective("autocomplete.service")) ? "openrouter" : "kilo";
        String model = settings.effective("autocomplete.model") instanceof String m ? m : null;
        String key = secrets == null ? null : secrets.load(service.equals("openrouter") ? "autocomplete.openrouter.apiKey" : "autocomplete.kilo.apiKey");
        if (key != null) {
            key = key.trim();
            if (key.isEmpty()) {
                key = null;
            }
        }
        String modelId = resolveModelId(service, model, key != null);
        if (modelId == null) {
            return "";
        }
        String override = System.getenv(TEST_URL_ENV);
        String url = override != null && !override.isEmpty()
                ? override
                : service.equals("openrouter") ? OPENROUTER_URL : KILO_URL;
        String reply = request(url, service, key, buildBody(modelId, parsed));
        return reply == null ? "" : cleanReply(parsed.text(), parsed.context(), reply);
    }

    /** {@code request_completion}. */
    static String request(String url, String service, String key,
                          Map<String, Object> body) {
        try {
            var b = HttpRequest.newBuilder(URI.create(url))
                    .timeout(UPSTREAM_TIMEOUT)
                    .header("Content-Type", "application/json")
                    .POST(BodyPublishers.ofString(Json.write(body)));
            if (key != null) {
                b.header("Authorization", "Bearer " + key);
            }
            if (service.equals("openrouter")) {
                b.header("HTTP-Referer", "https://intentapp.dev");
                b.header("X-Title", "Intent");
            }
            var resp = CLIENT.send(b.build(), BodyHandlers.ofByteArray());
            if (resp.statusCode() < 200 || resp.statusCode() >= 300 || resp.body().length > MAX_RESPONSE_BYTES) {
                return null;
            }
            Object v = Json.parse(new String(resp.body(), StandardCharsets.UTF_8));
            if (v instanceof Map<?, ?> m
                    && m.get("choices") instanceof List<?> choices
                    && !choices.isEmpty()
                    && choices.getFirst() instanceof Map<?, ?> c
                    && c.get("message") instanceof Map<?, ?> msg
                    && msg.get("content") instanceof String content) {
                return content;
            }
            return null;
        } catch (IOException | RuntimeException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /** {@code clean_reply}. */
    static String cleanReply(String text, String context, String reply) {
        int nl = indexOfAny(reply, "\n\r");
        String firstLine = nl < 0 ? reply : reply.substring(0, nl);
        String unquoted = stripWrappingQuotes(firstLine);
        String withoutEcho = stripEcho(text, unquoted);
        unquoted = stripWrappingQuotes(withoutEcho);
        String sentence = cutAfterSentence(unquoted);
        String capped = sentence.codePointCount(0, sentence.length()) > MAX_COMPLETION_CHARS ? sentence.substring(0, sentence.offsetByCodePoints(0, MAX_COMPLETION_CHARS)) : sentence;
        String trimmed = trimEnd(capped);
        String start = trimStart(trimmed);
        if (start.isEmpty() || isJunk(text, context, start)) {
            return "";
        }
        return fixLeadingSpace(text, trimmed);
    }

    private static int indexOfAny(String s, String chars) {
        for (int i = 0; i < s.length(); i++) {
            if (chars.indexOf(s.charAt(i)) >= 0) {
                return i;
            }
        }
        return -1;
    }

    private static String trimEnd(String s) {
        int end = s.length();
        while (end > 0) {
            int cp = s.codePointBefore(end);
            if (!Plugins.rustWhitespace(cp)) {
                break;
            }
            end -= Character.charCount(cp);
        }
        return s.substring(0, end);
    }

    private static String trimStart(String s) {
        int i = 0;
        while (i < s.length()) {
            int cp = s.codePointAt(i);
            if (!Plugins.rustWhitespace(cp)) {
                break;
            }
            i += Character.charCount(cp);
        }
        return s.substring(i);
    }

    private static String fixLeadingSpace(String text, String reply) {
        String rest = trimStart(reply);
        if (!text.isEmpty() && Plugins.rustWhitespace(text.codePointBefore(text.length()))) {
            return rest;
        }
        if (rest.length() == reply.length()) {
            return reply;
        }
        return " " + rest;
    }

    private static boolean isJunk(String text, String context, String reply) {
        if (reply.codePoints().anyMatch(Character::isISOControl)) {
            return true;
        }
        Predicate<String> angle = s -> s.indexOf('<') >= 0 || s.indexOf('>') >= 0;
        return angle.test(reply) && !angle.test(context) && !angle.test(text);
    }

    private static final int[][] PAIRS = {{'"', '"'}, {'\'', '\''}, {'`', '`'},
            {0x201c, 0x201d}, {0x2018, 0x2019}};

    static String stripWrappingQuotes(String s) {
        String current = s;
        while (true) {
            String trimmed = SkillService.rustTrim(current);
            if (trimmed.codePointCount(0, trimmed.length()) < 2) {
                return current;
            }
            int first = trimmed.codePointAt(0);
            int last = trimmed.codePointBefore(trimmed.length());
            boolean pair = false;
            for (int[] p : PAIRS) {
                if (p[0] == first && p[1] == last) {
                    pair = true;
                    break;
                }
            }
            if (!pair) {
                return current;
            }
            String inner = trimmed.substring(Character.charCount(first), trimmed.length() - Character.charCount(last));
            if (inner.indexOf(new String(Character.toChars(first))) >= 0 || inner.indexOf(new String(Character.toChars(last))) >= 0) {
                return current;
            }
            current = inner;
        }
    }

    static String stripEcho(String text, String reply) {
        if (text.isEmpty()) {
            return reply;
        }
        String rest = stripPrefixCi(reply, text);
        if (rest != null) {
            return rest;
        }
        String trimmed = trimEnd(text);
        if (!trimmed.isEmpty() && trimmed.length() != text.length()) {
            rest = stripPrefixCi(reply, trimmed);
            if (rest != null) {
                return trimStart(rest);
            }
        }
        return stripTrailingEcho(text, reply);
    }

    /**
     * Drop the longest run of whole words at the start of {@code reply} that
     * repeats the last words of {@code text}, case-insensitively (#4129).
     */
    static String stripTrailingEcho(String text, String reply) {
        var draft = new ArrayList<String>();
        for (int[] span : wordSpans(text, Integer.MAX_VALUE)) {
            draft.add(text.substring(span[0], span[1]));
        }
        var words = wordSpans(reply, draft.size());
        boolean endsWs = !text.isEmpty() && Plugins.rustWhitespace(text.codePointBefore(text.length()));
        boolean startsWs = !reply.isEmpty() && Plugins.rustWhitespace(reply.codePointAt(0));
        boolean midWord = !endsWs && !startsWs;
        int minCount = midWord ? 2 : 1;
        for (int count = words.size();
             count >= minCount;
             count--) {
            int tailStart = draft.size() - count;
            boolean headRepeats = true;
            for (int j = 0; j < count - 1; j++) {
                int[] span = words.get(j);
                if (!eqCi(draft.get(tailStart + j), reply.substring(span[0], span[1]))) {
                    headRepeats = false;
                    break;
                }
            }
            if (!headRepeats) {
                continue;
            }
            String lastDraft = draft.get(draft.size() - 1);
            int[] lastSpan = words.get(count - 1);
            String punct = stripPrefixCi(reply.substring(lastSpan[0], lastSpan[1]), lastDraft);
            if (punct != null && punct.codePoints().noneMatch(Character::isLetterOrDigit)) {
                return reply.substring(lastSpan[1] - punct.length());
            }
        }
        return reply;
    }

    private static List<int[]> wordSpans(String s, int max) {
        var spans = new ArrayList<int[]>();
        int start = -1;
        for (int i = 0; i < s.length(); ) {
            if (spans.size() == max) {
                break;
            }
            int cp = s.codePointAt(i);
            boolean ws = Plugins.rustWhitespace(cp);
            if (ws && start >= 0) {
                spans.add(new int[] {start, i});
                start = -1;
            } else if (!ws && start < 0) {
                start = i;
            }
            i += Character.charCount(cp);
        }
        if (start >= 0 && spans.size() < max) {
            spans.add(new int[] {start, s.length()});
        }
        return spans;
    }

    private static boolean eqCi(String a, String b) {
        String rest = stripPrefixCi(a, b);
        return rest != null && rest.isEmpty();
    }

    private static String stripPrefixCi(String reply, String prefix) {
        int ri = 0;
        int pi = 0;
        while (pi < prefix.length()) {
            if (ri >= reply.length()) {
                return null;
            }
            int p = prefix.codePointAt(pi);
            int r = reply.codePointAt(ri);
            if (r != p && !new String(Character.toChars(r))
                    .toLowerCase(Locale.ROOT)
                    .equals(new String(Character.toChars(p)).toLowerCase(Locale.ROOT))) {
                return null;
            }
            pi += Character.charCount(p);
            ri += Character.charCount(r);
        }
        return reply.substring(ri);
    }

    static String cutAfterSentence(String s) {
        for (int i = 0; i < s.length(); ) {
            int c = s.codePointAt(i);
            int next = i + Character.charCount(c);
            if (c == '.' || c == '?' || c == '!') {
                if (next >= s.length()) {
                    return s;
                }
                if (Plugins.rustWhitespace(s.codePointAt(next))) {
                    return s.substring(0, next);
                }
            }
            i = next;
        }
        return s;
    }
}
