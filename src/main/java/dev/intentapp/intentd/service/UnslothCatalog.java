package dev.intentapp.intentd.service;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.zip.GZIPInputStream;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.ModelCatalog.Fetch;

/**
 * The {@code unsloth} model catalog (intentd {@code provider_models}
 * {@code fetch_unsloth_models}): the Hugging Face {@code unsloth} org's GGUF
 * repos, one row per repo (never per quant), text-output repos only, sorted by
 * downloads then trending score, and filtered to repos estimated to fit within
 * 70% of RAM (Q4-class 0.6 bytes per parameter plus 1 GiB). The Hugging Face
 * base honours {@link UnslothServers#HF_API_BASE_ENV}.
 */
final class UnslothCatalog {
    static final Duration TIMEOUT = Duration.ofSeconds(10);
    static final int MAX_BODY_BYTES = 32 * 1024 * 1024;
    static final String QUERY = "/api/models?author=unsloth&filter=gguf&limit=1000" + "&expand%5B%5D=downloads&expand%5B%5D=trendingScore&expand%5B%5D=private" + "&expand%5B%5D=pipeline_tag&expand%5B%5D=gguf";
    static final double BYTES_PER_PARAM_Q4 = 0.6;

    private UnslothCatalog() {}

    record HfRepo(String id, long downloads, double trendingScore,
                  Double ggufParamsBillion, String pipelineTag) {
        Double paramsBillion() {
            Double name = parseParamCountBillions(id);
            if (ggufParamsBillion != null && name != null) {
                return Math.max(ggufParamsBillion, name);
            }
            return ggufParamsBillion != null ? ggufParamsBillion : name;
        }

        boolean outputsText() {
            return pipelineTag == null || pipelineTag.endsWith("-to-text") || List.of("text-generation", "text2text-generation", "any-to-any", "translation").contains(pipelineTag);
        }
    }

    static Fetch fetch() {
        String body;
        try {
            body = fetchBody(UnslothServers.hfApiBase() + QUERY);
        } catch (IOException e) {
            return Fetch.unavailable("unsloth", e.getMessage());
        }
        long total = AgentRuntime.totalMemoryBytes();
        return outcome(body, total > 0 ? total : null);
    }

    static String fetchBody(String url) throws IOException {
        var client = HttpClient.newBuilder()
                .connectTimeout(TIMEOUT)
                .followRedirects(Redirect.NORMAL)
                .build();
        HttpResponse<InputStream> resp;
        try {
            resp = client.send(
                    HttpRequest.newBuilder(URI.create(url))
                            .timeout(TIMEOUT)
                            .header("Accept", "application/json")
                            .header("Accept-Encoding", "gzip")
                            .GET()
                            .build(),
                    BodyHandlers.ofInputStream());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("huggingface request failed: interrupted");
        } catch (IOException | IllegalArgumentException e) {
            throw new IOException("huggingface request failed: " + e.getMessage());
        }
        if (resp.statusCode() < 200 || resp.statusCode() > 299) {
            resp.body().close();
            throw new IOException("huggingface returned " + resp.statusCode());
        }
        byte[] raw;
        try (InputStream in = resp.body()) {
            raw = readCapped(in, MAX_BODY_BYTES);
        } catch (IOException e) {
            throw new IOException("failed to read huggingface response: " + e.getMessage());
        }
        return decode(resp.headers()
                          .firstValue("Content-Encoding")
                          .orElse(null),
                raw);
    }

    private static byte[] readCapped(InputStream in, int max) throws IOException {
        var out = new ByteArrayOutputStream();
        byte[] buf = new byte[65536];
        int n;
        while ((n = in.read(buf)) > 0) {
            if (out.size() + n > max) {
                throw new IOException("huggingface response exceeds " + max + " bytes");
            }
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    /** {@code decode_hf_body}. */
    static String decode(String encoding, byte[] body) throws IOException {
        String enc = encoding == null ? "" : encoding.strip();
        byte[] decoded;
        if (enc.isEmpty() || enc.equalsIgnoreCase("identity")) {
            decoded = body;
        } else if (enc.equalsIgnoreCase("gzip") || enc.equalsIgnoreCase("x-gzip")) {
            try (var in = new GZIPInputStream(new ByteArrayInputStream(body))) {
                decoded = readCapped(in, MAX_BODY_BYTES);
            } catch (IOException e) {
                throw new IOException(e.getMessage().startsWith("huggingface response exceeds") ? e.getMessage() : "failed to decompress huggingface response: " + e.getMessage());
            }
        } else {
            throw new IOException("huggingface returned unsupported content-encoding " + enc);
        }
        return new String(decoded, StandardCharsets.UTF_8);
    }

    /** {@code parse_hf_unsloth_response}. */
    static List<HfRepo> parse(String body) {
        var out = new ArrayList<HfRepo>();
        Object root;
        try {
            root = Json.parse(body);
        } catch (RuntimeException e) {
            return out;
        }
        if (!(root instanceof List<?> entries)) {
            return out;
        }
        for (Object o : entries) {
            if (!(o instanceof Map<?, ?> e)
                    || Boolean.TRUE.equals(e.get("private"))
                    || !(e.get("id") instanceof String rawId)
                    || rawId.strip().isEmpty()) {
                continue;
            }
            long downloads = e.get("downloads") instanceof Long d && d >= 0
                    ? d
                    : 0;
            double trending = e.get("trendingScore") instanceof Number t ? t.doubleValue() : 0.0;
            Double params = e.get("gguf") instanceof Map<?, ?> g && g.get("total") instanceof Number total && total.doubleValue() > 0
                    ? total.doubleValue() / 1e9
                    : null;
            String tag = e.get("pipeline_tag") instanceof String t ? t : null;
            out.add(new HfRepo(rawId.strip(), downloads, trending, params, tag));
        }
        return out;
    }

    /** {@code parse_param_count_billions}. */
    static Double parseParamCountBillions(String repoId) {
        String name = repoId.substring(repoId.lastIndexOf('/') + 1);
        for (String token : name.split("[^A-Za-z0-9.]+")) {
            if (token.isEmpty()) {
                continue;
            }
            Double v = parseSizeToken(token);
            if (v != null) {
                return v;
            }
        }
        return null;
    }

    private static Double parseSizeToken(String token) {
        String lower = token.toLowerCase(Locale.ROOT);
        char last = lower.charAt(lower.length() - 1);
        double unit;
        if (last == 'b') {
            unit = 1e9;
        } else if (last == 'm') {
            unit = 1e6;
        } else {
            return null;
        }
        String digits = lower.substring(0, lower.length() - 1);
        if (digits.isEmpty()) {
            return null;
        }
        if (digits.startsWith("a") && digits.length() > 1 && Character.isDigit(digits.charAt(1))) {
            return null;
        }
        if (digits.chars()
                  .filter(c -> c == '.')
                  .count()
                > 1
                || !digits.chars().allMatch(c -> (c >= '0' && c <= '9') || c == '.')) {
            return null;
        }
        try {
            return Double.parseDouble(digits) * unit / 1e9;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static boolean fitsWithinRam(double paramsBillion, long totalRam) {
        return paramsBillion * 1e9 * BYTES_PER_PARAM_Q4 + UnslothServers.FIT_HEADROOM_BYTES <= (double) totalRam * UnslothServers.RAM_FIT_FRACTION;
    }

    static String displayName(String repoId) {
        String name = repoId.substring(repoId.lastIndexOf('/') + 1);
        return name.length() >= 5 && name.substring(name.length() - 5).equalsIgnoreCase("-gguf")
                ? name.substring(0, name.length() - 5)
                : name;
    }

    static String thousands(long n) {
        return String.format(Locale.ROOT, "%,d", n);
    }

    static Map<String, Object> row(HfRepo r) {
        return ProviderModelParse.wireRow(r.id(), displayName(r.id()), "unsloth",
                thousands(r.downloads()) + " downloads");
    }

    /** {@code unsloth_fetch_outcome}. */
    static Fetch outcome(String body, Long totalRam) {
        var repos = parse(body);
        if (repos.isEmpty()) {
            return Fetch.unavailable("unsloth", "no models reported");
        }
        var sorted = new ArrayList<HfRepo>();
        for (var r : repos) {
            if (r.outputsText()) {
                sorted.add(r);
            }
        }
        sorted.sort(Comparator.comparingLong(HfRepo::downloads)
                .reversed()
                .thenComparing(Comparator.comparingDouble(HfRepo::trendingScore).reversed()));
        var rows = new ArrayList<Map<String, Object>>();
        int hidden = 0;
        for (var r : sorted) {
            Double params = r.paramsBillion();
            if (totalRam == null || params != null && fitsWithinRam(params, totalRam)) {
                rows.add(row(r));
            } else {
                hidden++;
            }
        }
        if (rows.isEmpty()) {
            return Fetch.unavailable("unsloth", "no models reported (all " + hidden + " repos too large for available memory or of unknown size)");
        }
        if (hidden > 0) {
            return new Fetch(new ArrayList<>(rows), "unsloth: " + hidden + " repo(s) hidden (estimated to exceed available memory, or size unknown)", null);
        }
        return Fetch.ok(rows);
    }
}
