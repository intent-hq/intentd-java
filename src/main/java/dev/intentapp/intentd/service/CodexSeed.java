package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

import dev.intentapp.intentd.config.Toml;

/**
 * {@code minimal_codex_config_seed}: the parts of the user's Codex
 * {@code config.toml} an isolated probe home keeps — the model, effort and
 * provider (top level, overridden by the selected profile) and each model
 * provider's transport and auth fields. MCP servers, hooks and other policy
 * are never copied.
 */
final class CodexSeed {
    private CodexSeed() {}

    private static final Logger LOG = Logger.getLogger(CodexSeed.class.getName());

    static final List<String> SEED_KEYS = List.of("model", "model_reasoning_effort", "model_provider");

    static final List<String> PROVIDER_KEYS = List.of(
            "name",
            "base_url",
            "env_key",
            "env_key_instructions",
            "wire_api",
            "http_headers",
            "env_http_headers",
            "requires_openai_auth",
            "request_max_retries",
            "stream_max_retries",
            "stream_idle_timeout_ms");

    static String minimalConfigSeed(Path path) {
        String text;
        try {
            text = Files.readString(path);
        } catch (NoSuchFileException e) {
            return null;
        } catch (IOException e) {
            LOG.warning("could not read user codex config.toml; seeding nothing: " + e);
            return null;
        }
        Map<String, Object> doc;
        try {
            doc = new Toml(text).values();
        } catch (RuntimeException e) {
            LOG.warning("user codex config.toml is malformed; seeding nothing");
            return null;
        }
        var top = new LinkedHashMap<String, Object>();
        for (String key : SEED_KEYS) {
            if (doc.get(key) instanceof String v) {
                top.put(key, v);
            }
        }
        if (doc.get("profile") instanceof String name && doc.get("profiles") instanceof Map<?, ?> profiles && profiles.get(name) instanceof Map<?, ?> profile) {
            for (String key : SEED_KEYS) {
                if (profile.get(key) instanceof String v) {
                    top.put(key, v);
                }
            }
        }
        var providers = new LinkedHashMap<String, Map<String, Object>>();
        if (doc.get("model_providers") instanceof Map<?, ?> mp) {
            for (var e : mp.entrySet()) {
                if (!(e.getValue() instanceof Map<?, ?> provider)) {
                    continue;
                }
                var kept = new LinkedHashMap<String, Object>();
                for (String key : PROVIDER_KEYS) {
                    if (provider.containsKey(key)) {
                        kept.put(key, provider.get(key));
                    }
                }
                if (!kept.isEmpty()) {
                    providers.put(String.valueOf(e.getKey()), kept);
                }
            }
        }
        if (top.isEmpty() && providers.isEmpty()) {
            return null;
        }
        var out = new StringBuilder();
        top.forEach(
                (k, v) -> out.append(key(k))
                             .append(" = ")
                             .append(value(v))
                             .append('\n'));
        providers.forEach((name, fields) -> {
            out.append('\n')
               .append("[model_providers.")
               .append(key(name))
               .append("]\n");
            fields.forEach(
                    (k, v) -> out.append(key(k))
                                 .append(" = ")
                                 .append(value(v))
                                 .append('\n'));
        });
        return out.toString();
    }

    static String key(String k) {
        if (!k.isEmpty() && k.chars().allMatch(c ->
                (c >= 'a' && c <= 'z')
                        || (c >= 'A' && c <= 'Z')
                        || (c >= '0' && c <= '9')
                        || c == '_'
                        || c == '-')) {
            return k;
        }
        return string(k);
    }

    static String string(String s) {
        var sb = new StringBuilder("\"");
        s.codePoints().forEach(c -> {
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    if (c < 0x20 || c == 0x7F) {
                        sb.append(String.format("\\u%04X", c));
                    } else {
                        sb.appendCodePoint(c);
                    }
                }
            }
        });
        return sb.append('"').toString();
    }

    static String value(Object v) {
        return switch (v) {
            case String s -> string(s);
            case Boolean b -> b.toString();
            case Long l -> l.toString();
            case Integer i -> i.toString();
            case Double d ->
                    Toml.rustDisplay(d).contains(".")
                                    || Toml.rustDisplay(d).contains("e")
                                    || d.isNaN()
                                    || d.isInfinite()
                            ? (d.isNaN()
                                    ? "nan"
                                    : d.isInfinite()
                                            ? (d > 0 ? "inf" : "-inf")
                                            : Toml.rustDisplay(d))
                            : Toml.rustDisplay(d) + ".0";
            case Map<?, ?> m -> {
                var sb = new StringBuilder("{ ");
                boolean first = true;
                for (var e : m.entrySet()) {
                    if (!first) {
                        sb.append(", ");
                    }
                    first = false;
                    sb.append(key(String.valueOf(e.getKey())))
                      .append(" = ")
                      .append(value(e.getValue()));
                }
                yield first ? "{}" : sb.append(" }").toString();
            }
            case List<?> l -> {
                var sb = new StringBuilder("[");
                for (int i = 0; i < l.size(); i++) {
                    if (i > 0) {
                        sb.append(", ");
                    }
                    sb.append(value(l.get(i)));
                }
                yield sb.append(']').toString();
            }
            case null -> "\"\"";
            default -> string(String.valueOf(v));
        };
    }
}
