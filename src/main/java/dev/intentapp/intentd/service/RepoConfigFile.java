package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * A repository's {@code .intent/config.json} (intentd {@code repo_config} and
 * {@code intent_core::RepoConfig}). Reads are tolerant: a missing,
 * unreadable, non-object or schema-invalid file reads as empty. {@link
 * #normalize} checks the schema with serde's error texts and returns the
 * config in serde's field order (known fields, then unknown keys sorted).
 */
final class RepoConfigFile {
    private RepoConfigFile() {}

    static final String GITIGNORE =
            """
            # Intent workspace config directory
            # Only config.json is tracked in git — everything else is local
            *
            !.gitignore
            !config.json
            """;

    private static final List<String> STRING_FIELDS = List.of("branchPrefix", "setupScript", "instructions", "runScript", "archiveScript", "cacheWarmScript");
    private static final List<String> SCRIPT_FIELDS = List.of("name", "command", "mode", "category", "cwd", "env",
            "autoStart");
    private static final List<String> MODES = List.of("service", "command");
    private static final List<String> CATEGORIES = List.of("dev", "build", "test", "lint", "typecheck", "format",
            "storybook", "other");

    /** A schema violation, with serde's message. */
    static final class SchemaException extends RuntimeException {
        SchemaException(String message) {
            super(message, null, false, false);
        }
    }

    static Path file(Path repo) {
        return repo.resolve(".intent").resolve("config.json");
    }

    /**
     * {@code read_raw_config_object}: the file's object when it fits the
     * schema, else empty.
     */
    static Map<String, Object> readRaw(Path repo) {
        try {
            if (Json.parse(Files.readString(file(repo))) instanceof Map<?, ?> m) {
                @SuppressWarnings("unchecked")
                var map = (Map<String, Object>) m;
                normalize(map);
                return map;
            }
        } catch (IOException | ParseException | SchemaException e) {
            // Tolerant, as intentd.
        }
        return new LinkedHashMap<>();
    }

    /** {@code read_repo_config}: the typed config, or empty. */
    static Map<String, Object> read(Path repo) {
        return normalize(readRaw(repo));
    }

    /** The repository's {@code branchPrefix}, or null. */
    static String branchPrefix(Path repo) {
        return read(repo).get("branchPrefix") instanceof String s ? s : null;
    }

    /**
     * {@code ensure_intent_dir}: create {@code .intent/} and its {@code
     * .gitignore} (never overwritten).
     */
    static void ensureDir(Path repo) {
        Path dir = repo.resolve(".intent");
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw RpcException.internal("Failed to create .intent directory: " + FileService.ioText(e));
        }
        Path ignore = dir.resolve(".gitignore");
        if (!Files.exists(ignore)) {
            try {
                Files.writeString(ignore, GITIGNORE);
            } catch (IOException e) {
                throw RpcException.internal("Failed to write .intent/.gitignore: " + FileService.ioText(e));
            }
        }
    }

    /**
     * {@code merge_repo_config}: present keys overwrite, absent keys stay,
     * {@code null} clears. Writes atomically (intentd truncates in place, so a
     * concurrent read could see a partial file and read it as empty).
     */
    static synchronized Map<String, Object> merge(Path repo, Map<String, Object> patch) {
        ensureDir(repo);
        Map<String, Object> merged = readRaw(repo);
        for (var e : patch.entrySet()) {
            if (e.getValue() == null) {
                merged.remove(e.getKey());
            } else {
                merged.put(e.getKey(), e.getValue());
            }
        }
        Map<String, Object> config;
        try {
            config = normalize(merged);
        } catch (SchemaException e) {
            throw RpcException.invalidParams("invalid params: invalid config: " + e.getMessage());
        }
        Path target = file(repo);
        Path tmp = target.resolveSibling(".config.json.tmp-" + ProcessHandle.current().pid());
        try {
            Files.write(tmp, (Json.writePretty(config) + "\n").getBytes(StandardCharsets.UTF_8));
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException ignored) {
                // Best effort.
            }
            throw RpcException.internal("Failed to write repo config: " + FileService.ioText(e));
        }
        return config;
    }

    // ---- schema (serde) ----------------------------------------------------------------------

    /** serde's {@code Unexpected} text for a JSON value. */
    static String unexpected(Object v) {
        return switch (v) {
            case null -> "null";
            case String s -> "string " + Toml.rustDebug(s);
            case Boolean b -> "boolean `" + b + "`";
            case Long l -> "integer `" + l + "`";
            case Double d -> "floating point `" + Json.writeDouble(d) + "`";
            case List<?> l -> "sequence";
            case Map<?, ?> m -> "map";
            default -> String.valueOf(v);
        };
    }

    private static SchemaException invalidType(Object v, String expected) {
        return new SchemaException("invalid type: " + unexpected(v) + ", expected " + expected);
    }

    /**
     * {@code serde_json::from_value::<RepoConfig>} then serialize: the config
     * in serde's shape.
     */
    static Map<String, Object> normalize(Map<String, Object> raw) {
        var known = new LinkedHashMap<String, Object>();
        var extra = new TreeMap<String, Object>(GitService::byteCompare);
        for (var e : raw.entrySet()) {
            String key = e.getKey();
            Object v = e.getValue();
            if (STRING_FIELDS.contains(key)) {
                if (v != null) {
                    known.put(key, string(v));
                }
            } else if (key.equals("scripts")) {
                if (v != null) {
                    if (!(v instanceof List<?> list)) {
                        throw invalidType(v, "a sequence");
                    }
                    var scripts = new ArrayList<Object>();
                    for (Object s : list) {
                        scripts.add(script(s));
                    }
                    known.put(key, scripts);
                }
            } else {
                extra.put(key, v);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        for (String f : STRING_FIELDS) {
            if (known.containsKey(f)) {
                out.put(f, known.get(f));
            }
        }
        if (known.containsKey("scripts")) {
            out.put("scripts", known.get("scripts"));
        }
        out.putAll(extra);
        return out;
    }

    private static String string(Object v) {
        if (v instanceof String s) {
            return s;
        }
        throw invalidType(v, "a string");
    }

    private static String variant(Object v, List<String> variants) {
        String name;
        if (v instanceof String s) {
            name = s;
        } else if (v instanceof Map<?, ?> m) {
            if (m.size() != 1) {
                throw new SchemaException("invalid value: map, expected map with a single key");
            }
            var e = m.entrySet()
                     .iterator()
                     .next();
            name = (String) e.getKey();
            if (variants.contains(name) && e.getValue() != null) {
                throw invalidType(e.getValue(), "unit");
            }
        } else {
            throw invalidType(v, "string or map");
        }
        if (!variants.contains(name)) {
            String expected = variants.size() == 2 ? "`"
                    + variants.get(0)
                    + "` or `"
                    + variants.get(1)
                    + "`"
                    : "one of `" + String.join("`, `", variants) + "`";
            throw new SchemaException("unknown variant `" + name + "`, expected " + expected);
        }
        return name;
    }

    /** One {@code RepoScript} field value, normalized. */
    private static Object scriptField(String field, Object v) {
        return switch (field) {
            case "name", "command" -> string(v);
            case "mode" -> variant(v, MODES);
            case "category" -> v == null ? null : variant(v, CATEGORIES);
            case "cwd" -> v == null ? null : string(v);
            case "env" -> {
                if (v == null) {
                    yield null;
                }
                if (!(v instanceof Map<?, ?> m)) {
                    throw invalidType(v, "a map");
                }
                var env = new TreeMap<String, Object>(GitService::byteCompare);
                for (var e : m.entrySet()) {
                    env.put((String) e.getKey(), string(e.getValue()));
                }
                yield new LinkedHashMap<>(env);
            }
            case "autoStart" -> {
                if (v == null || v instanceof Boolean) {
                    yield v;
                }
                throw invalidType(v, "a boolean");
            }
            default -> throw new IllegalStateException(field);
        };
    }

    /**
     * A {@code RepoScript} from a map or (as serde allows) a positional
     * array. Unlike intentd, which drops unknown script keys when it
     * rewrites the file, unknown keys are kept, after the known fields.
     */
    private static Map<String, Object> script(Object v) {
        var known = new LinkedHashMap<String, Object>();
        var extra = new TreeMap<String, Object>(GitService::byteCompare);
        if (v instanceof Map<?, ?> m) {
            for (var e : m.entrySet()) {
                String key = (String) e.getKey();
                if (SCRIPT_FIELDS.contains(key)) {
                    known.put(key, scriptField(key, e.getValue()));
                } else {
                    extra.put(key, e.getValue());
                }
            }
            for (String required : List.of("name", "command", "mode")) {
                if (!known.containsKey(required)) {
                    throw new SchemaException("missing field `" + required + "`");
                }
            }
        } else if (v instanceof List<?> list) {
            for (int i = 0; i < list.size(); i++) {
                if (i == SCRIPT_FIELDS.size()) {
                    throw new SchemaException("invalid length " + list.size() + ", expected fewer elements in array");
                }
                known.put(SCRIPT_FIELDS.get(i),
                        scriptField(SCRIPT_FIELDS.get(i), list.get(i)));
            }
            if (list.size() < 3) {
                throw new SchemaException("invalid length " + list.size() + ", expected struct RepoScript with 7 elements");
            }
        } else {
            throw invalidType(v, "struct RepoScript");
        }
        var out = new LinkedHashMap<String, Object>();
        for (String f : SCRIPT_FIELDS) {
            if (known.get(f) != null) {
                out.put(f, known.get(f));
            }
        }
        out.putAll(extra);
        return out;
    }
}
