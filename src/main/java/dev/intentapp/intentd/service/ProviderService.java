package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Logger;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.ProfileActivation.Changes;

/**
 * The provider registry and named provider profiles (PROTOCOL §5.54), ported
 * from intentd's {@code provider_catalog.rs}, {@code provider_profiles.rs} and
 * {@code provider_profiles/remote.rs}. The registry is generated from {@code
 * intent_providers::ACP_PROVIDERS} into {@code providers.json}. Profile
 * metadata lives in {@code <data>/provider-profiles.json}, each environment in
 * the secret store ({@code providerProfiles.<id>.env}, returned masked), and
 * the remote-machine choices in {@code provider-remote-compatible.json}.
 * {@code activation.runningProcesses} and an agent's {@code
 * usingEarlierProfileSettings} come from the live-process registry
 * ({@link ProfileActivation}).
 */
public final class ProviderService {
    private static final Logger LOG = Logger.getLogger(ProviderService.class.getName());

    static final String PROFILES_FILE = "provider-profiles.json";
    static final String CHOICES_FILE = "provider-remote-compatible.json";
    static final String MASK = "********";
    static final String DEFAULT_NAME = "Default";
    static final int MAX_PROFILES_PER_BASE = 32;
    static final int MAX_ENV_ENTRIES = 64;
    static final int MAX_NAME_CHARS = 64;
    static final int MAX_KEY_CHARS = 128;
    static final int MAX_VALUE_BYTES = 32 * 1024;
    static final String ID_ALPHABET = "0123456789abcdefghjkmnpqrstvwxyz";
    static final String NOT_MARKED = "not-marked";
    static final String ACCOUNT_FOLDER = "account-folder";

    /** The generated {@code ACP_PROVIDERS}, in registry order. */
    static final List<Map<String, Object>> PROVIDERS = loadRegistry();

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> loadRegistry() {
        try (InputStream in = ProviderService.class.getResourceAsStream("/dev/intentapp/intentd/providers/providers.json")) {
            return (List<Map<String, Object>>) Json.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException | ParseException e) {
            throw new IllegalStateException("providers.json: " + e, e);
        }
    }

    static Map<String, Object> provider(String id) {
        return PROVIDERS.stream()
                        .filter(p -> id.equals(p.get("id")))
                        .findFirst()
                        .orElse(null);
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> profileSpec(String base) {
        Map<String, Object> p = provider(base);
        return p == null ? null : (Map<String, Object>) p.get("profile");
    }

    /** {@code PROFILE_BASE_PROVIDERS}: bases with profile support, registry order. */
    static final List<String> PROFILE_BASES = PROVIDERS.stream()
            .filter(p -> p.get("profile") != null)
            .map(p -> (String) p.get("id"))
            .toList();

    @SuppressWarnings("unchecked")
    private static List<String> specList(String key) {
        var out = new ArrayList<String>();
        for (String base : PROFILE_BASES) {
            out.addAll((List<String>) profileSpec(base).get(key));
        }
        return out;
    }

    static final List<String> ACCOUNT_DIR_KEYS = specList("accountDirKeys");
    static final List<String> CREDENTIAL_KEYS = specList("credentialKeys");

    // ---- persisted state ----------------------------------------------------------------------

    record Meta(String id, String baseProvider, String name,
                String createdAt, String updatedAt, boolean backup) {
        String ref() {
            return baseProvider + "@" + id;
        }

        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("id", id);
            m.put("baseProvider", baseProvider);
            m.put("name", name);
            m.put("createdAt", createdAt);
            m.put("updatedAt", updatedAt);
            if (backup) {
                m.put("backup", true);
            }
            return m;
        }

        Map<String, Object> summary() {
            var m = new LinkedHashMap<String, Object>();
            m.put("id", id);
            m.put("providerRef", ref());
            m.put("baseProviderId", baseProvider);
            m.put("name", name);
            m.put("backup", backup);
            return m;
        }
    }

    record DefaultMeta(String name, String envId) {
        boolean empty() {
            return name == null && envId == null;
        }
    }

    /** One stored env entry: {@code value} null for {@code unset}. */
    record Entry(String key, String value) {
        boolean set() {
            return value != null;
        }

        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("kind", set() ? "set" : "unset");
            m.put("key", key);
            if (set()) {
                m.put("value", value);
            }
            return m;
        }

        Map<String, Object> masked() {
            var m = new LinkedHashMap<String, Object>();
            m.put("key", key);
            m.put("kind", set() ? "set" : "unset");
            if (set()) {
                m.put("value",
                        value.isEmpty() || isFolderKey(key)
                                ? value
                                : MASK);
            }
            return m;
        }
    }

    record EnvDoc(String fingerprint, List<Entry> entries) {
        static final EnvDoc EMPTY = new EnvDoc("", List.of());

        String encode() {
            var m = new LinkedHashMap<String, Object>();
            m.put("fingerprint", fingerprint);
            m.put("entries",
                    entries.stream()
                           .map(Entry::wire)
                           .toList());
            return Json.write(m);
        }
    }

    private final Path file;
    private final Path choicesFile;
    private final SecretStore secrets;
    private final EventBus events;
    private volatile SettingsService settings;
    private final Object mutation = new Object();
    private final AtomicLong revision = new AtomicLong();

    /** null: the file is unreadable (every call fails). */
    private List<Meta> profiles;

    private List<Map<String, Object>> skipped = List.of();
    private Map<String, DefaultMeta> defaults = new TreeMap<>();
    private List<String> pending = List.of();

    /** null: unreadable; else {profiles: {id: bool}, defaults: {base: bool}}. */
    private Map<String, Map<String, Boolean>> choices;

    public ProviderService(Path dataDir, SecretStore secrets, EventBus events) {
        this.file = dataDir.resolve(PROFILES_FILE);
        this.choicesFile = dataDir.resolve(CHOICES_FILE);
        this.secrets = secrets;
        this.events = events;
        load();
    }

    public void useSettings(SettingsService settings) {
        this.settings = settings;
    }

    public void register(Router router) {
        router.register("providers.catalog", (p, c) -> catalog());
        router.register("providers.profiles.list",
                (p, c) ->
                        list(p.raw().get("baseProviderId") instanceof String s ? s : null));
        router.register("providers.profiles.create", (p, c) -> create(p.raw()));
        router.register("providers.profiles.update",
                (p, c) -> update(requireStr(p, "profileId"), p.raw()));
        router.register("providers.profiles.delete", (p, c) -> delete(requireStr(p, "profileId")));
        router.register("providers.profiles.reorder", (p, c) -> reorder(p.raw()));
        router.register("providers.profiles.updateDefault", (p, c) -> updateDefault(p.raw()));
    }

    private static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    // ---- loading ------------------------------------------------------------------------------

    static boolean validId(String id) {
        if (id == null || id.isEmpty() || id.length() > 32) {
            return false;
        }
        char f = id.charAt(0);
        if (!((f >= 'a' && f <= 'z')
                || (f >= '0' && f <= '9'))) {
            return false;
        }
        return id.chars().allMatch(c ->
                (c >= 'a' && c <= 'z')
                        || (c >= '0' && c <= '9')
                        || c == '-');
    }

    static boolean unrenamedDefault(String name) {
        String n = SetContentRules.trimUnicode(name);
        return n.isEmpty() || fold(n).equals(fold(DEFAULT_NAME));
    }

    static String fold(String s) {
        return s.toLowerCase(Locale.ROOT);
    }

    @SuppressWarnings("unchecked")
    private void load() {
        Map<String, Object> parsed = null;
        boolean missing = false;
        try {
            parsed = Json.parse(Files.readString(file)) instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        } catch (NoSuchFileException e) {
            missing = true;
        } catch (IOException | ParseException e) {
            parsed = null;
        }
        if (missing) {
            profiles = new ArrayList<>();
        } else if (!parseFile(parsed)) {
            LOG.warning("provider profiles file is malformed or has an unknown version; profiles are unavailable until it is fixed");
            profiles = null;
        }
        choices = loadChoices();
    }

    @SuppressWarnings("unchecked")
    private boolean parseFile(Map<String, Object> f) {
        if (f == null || !(f.get("version") instanceof Long v) || !(f.get("profiles") instanceof List<?> rows)) {
            return false;
        }
        var defs = new TreeMap<String, DefaultMeta>();
        if (f.get("defaults") instanceof Map<?, ?> dm) {
            for (var e : dm.entrySet()) {
                if (!(e.getValue() instanceof Map<?, ?> d)) {
                    return false;
                }
                Object n = d.get("name");
                Object env = d.get("envId");
                if ((n != null && !(n instanceof String))
                        || (env != null && !(env instanceof String))) {
                    return false;
                }
                String name = n == null || unrenamedDefault((String) n)
                        ? null
                        : SetContentRules.trimUnicode((String) n);
                var meta = new DefaultMeta(name, (String) env);
                if (!meta.empty() && PROFILE_BASES.contains((String) e.getKey())) {
                    defs.put((String) e.getKey(), meta);
                }
            }
        } else if (f.containsKey("defaults")) {
            return false;
        }
        if (v != 1) {
            return false;
        }
        var metas = new ArrayList<Meta>();
        var skip = new ArrayList<Map<String, Object>>();
        for (Object o : rows) {
            if (!(o instanceof Map<?, ?> r) || !(r.get("baseProvider") instanceof String base)) {
                return false;
            }
            if (PROFILE_BASES.contains(base)) {
                if (!(r.get("id") instanceof String id)
                        || !(r.get("name") instanceof String name)
                        || !(r.get("createdAt") instanceof String ca)
                        || !(r.get("updatedAt") instanceof String ua)) {
                    return false;
                }
                Object b = r.get("backup");
                if (b != null && !(b instanceof Boolean)) {
                    return false;
                }
                metas.add(new Meta(id, base, name, ca, ua,
                        Boolean.TRUE.equals(b)));
            } else {
                if (!(r.get("id") instanceof String)) {
                    return false;
                }
                skip.add((Map<String, Object>) r);
            }
        }
        var pend = new ArrayList<String>();
        if (f.get("pendingEnvCleanup") instanceof List<?> pl) {
            for (Object o : pl) {
                if (!(o instanceof String s) || !validId(s)) {
                    return false;
                }
                pend.add(s);
            }
        }
        var ids = new HashSet<String>();
        for (Meta m : metas) {
            if (!validId(m.id()) || !ids.add(m.id())) {
                return false;
            }
        }
        for (var s : skip) {
            String id = (String) s.get("id");
            if (!validId(id) || !ids.add(id)) {
                return false;
            }
        }
        for (DefaultMeta d : defs.values()) {
            if (d.envId() != null && (!validId(d.envId()) || !ids.add(d.envId()))) {
                return false;
            }
        }
        profiles = metas;
        skipped = skip;
        defaults = defs;
        pending = pend;
        return true;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Map<String, Boolean>> loadChoices() {
        try {
            if (Json.parse(Files.readString(choicesFile)) instanceof Map<?, ?> m && Long.valueOf(1).equals(m.get("version"))) {
                var out = new LinkedHashMap<String, Map<String, Boolean>>();
                for (String k : List.of("profiles", "defaults")) {
                    var map = new TreeMap<String, Boolean>();
                    if (m.get(k) instanceof Map<?, ?> km) {
                        for (var e : km.entrySet()) {
                            if (!(e.getValue() instanceof Boolean b)) {
                                return null;
                            }
                            map.put((String) e.getKey(), b);
                        }
                    } else if (m.containsKey(k)) {
                        return null;
                    }
                    out.put(k, map);
                }
                return out;
            }
            LOG.warning("remote-compatible choices file is malformed or has an unknown version; every configuration reads as not marked until it is fixed");
            return null;
        } catch (NoSuchFileException e) {
            var out = new LinkedHashMap<String, Map<String, Boolean>>();
            out.put("profiles", new TreeMap<>());
            out.put("defaults", new TreeMap<>());
            return out;
        } catch (IOException | ParseException e) {
            return null;
        }
    }

    // ---- errors -------------------------------------------------------------------------------

    record FieldError(String field, String code, String message) {}

    private static RpcException profileError(boolean internal, String message, Map<String, Object> data) {
        return new RpcException(internal ? RpcException.INTERNAL : RpcException.INVALID_PARAMS, message, data);
    }

    static RpcException fieldErrors(List<FieldError> errors) {
        var rows = new ArrayList<Object>();
        for (FieldError e : errors) {
            var m = new LinkedHashMap<String, Object>();
            m.put("field", e.field());
            m.put("code", e.code());
            m.put("message", e.message());
            rows.add(m);
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "invalid-params");
        data.put("fieldErrors", rows);
        return profileError(false, "invalid params: provider profile validation failed", data);
    }

    private static RpcException unreadable() {
        return profileError(true, "provider profiles file is unreadable; fix or remove it and restart intentd",
                Map.of("code", "provider-profiles-unreadable"));
    }

    private static RpcException notFound(String id) {
        return profileError(false, "not found: provider profile " + id, Map.of("code", "not-found"));
    }

    private static RpcException invalid(String message) {
        return RpcException.invalidParams("invalid params: " + message);
    }

    /** The named profiles in order; empty when the file is unreadable. */
    List<Meta> profilesOrEmpty() {
        synchronized (mutation) {
            return profiles == null ? List.of() : List.copyOf(profiles);
        }
    }

    private List<Meta> profilesOrThrow() {
        if (profiles == null) {
            throw unreadable();
        }
        return profiles;
    }

    // ---- validation ---------------------------------------------------------------------------

    static boolean isFolderKey(String key) {
        return ACCOUNT_DIR_KEYS.stream().anyMatch(k -> k.equalsIgnoreCase(key));
    }

    static boolean validKey(String key) {
        if (key.isEmpty() || key.length() > MAX_KEY_CHARS) {
            return false;
        }
        char f = key.charAt(0);
        if (!((f >= 'a' && f <= 'z')
                || (f >= 'A' && f <= 'Z')
                || f == '_')) {
            return false;
        }
        return key.chars().allMatch(c ->
                (c >= 'a' && c <= 'z')
                        || (c >= 'A' && c <= 'Z')
                        || (c >= '0' && c <= '9')
                        || c == '_');
    }

    private static final List<String> LAUNCH_WIRED_KEYS = List.of("GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL", "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL", "GIT_CONFIG_PARAMETERS");

    /** {@code reserved_key_reason}. */
    @SuppressWarnings("unchecked")
    static String reservedKeyReason(String key, String base) {
        String upper = key.toUpperCase(Locale.ROOT);
        String lower = key.toLowerCase(Locale.ROOT);
        Map<String, Object> spec = profileSpec(base);
        String accountHint = spec != null && !((List<String>) spec.get("accountDirKeys")).isEmpty()
                ? "use " + ((List<String>) spec.get("accountDirKeys")).getFirst() + " to select an account"
                : "a profile does not select an account through it";
        if (spec != null) {
            for (Object o : (List<Object>) spec.get("reservedKeys")) {
                var pair = (List<String>) o;
                if (pair.get(0).equalsIgnoreCase(key)) {
                    return key + " is reserved: " + pair.get(1);
                }
            }
        }
        String reason = switch (upper) {
            case "PATH" -> "Intent rewrites PATH at launch with the enhanced executable path";
            case "CODEX_PATH", "CLAUDE_CODE_EXECUTABLE" -> "Intent selects the installed executable through this variable";
            case "CODEX_CONFIG" -> "Intent sets the enforced Codex policy after every env merge";
            case "NODE_OPTIONS" -> "Intent composes the adapter memory cap in NODE_OPTIONS";
            case "HOME", "USERPROFILE" -> "Intent reads " + upper + " to find the shared installation; " + accountHint;
            default -> {
                if (LAUNCH_WIRED_KEYS.stream().anyMatch(k -> k.equalsIgnoreCase(key))) {
                    yield "Intent sets this at launch (session wiring and commit identity)";
                }
                if (upper.startsWith("INTENT_") || upper.startsWith("INTENTD_")) {
                    yield "Intent owns its session and bootstrap variables";
                }
                if (lower.startsWith("npm_config_workspace") || lower.startsWith("npm_workspace") || lower.equals("npm_config_include_workspace_root")) {
                    yield "Intent removes npm workspace variables from adapter launches";
                }
                yield null;
            }
        };
        return reason == null ? null : key + " is reserved: " + reason;
    }

    /** One env write: kind set / unset / keep. */
    record Write(String kind, String key, String value) {}

    static List<Write> parseWrites(Object env) {
        if (!(env instanceof List<?> list)) {
            throw invalid("env must be an array");
        }
        var out = new ArrayList<Write>();
        for (int i = 0; i < list.size(); i++) {
            if (!(list.get(i) instanceof Map<?, ?> obj)) {
                throw invalid("env[" + i + "] must be an object");
            }
            if (!(obj.get("key") instanceof String key)) {
                throw invalid("env[" + i + "].key must be a string");
            }
            String kind = obj.get("kind") instanceof String k ? k : null;
            if ("set".equals(kind)) {
                if (!(obj.get("value") instanceof String value)) {
                    throw invalid("env[" + i + "].value must be a string");
                }
                out.add(new Write("set", key, value));
            } else if ("unset".equals(kind) || "keep".equals(kind)) {
                out.add(new Write(kind, key, null));
            } else {
                throw invalid("env[" + i + "].kind must be \"set\", \"unset\" or \"keep\"");
            }
        }
        return out;
    }

    private static List<Write> optEnv(Map<String, Object> params) {
        Object env = params.get("env");
        return env == null ? null : parseWrites(env);
    }

    private static String optString(Map<String, Object> params, String key) {
        Object v = params.get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            return s;
        }
        throw invalid(key + " must be a string");
    }

    private static Boolean optBool(Map<String, Object> params, String key) {
        if (!params.containsKey(key)) {
            return null;
        }
        if (params.get(key) instanceof Boolean b) {
            return b;
        }
        throw invalid(key + " must be a boolean");
    }

    /** {@code validate_env}. */
    static List<Entry> validateEnv(List<Write> writes, String base, List<Entry> saved,
            List<FieldError> errors) {
        if (writes.size() > MAX_ENV_ENTRIES) {
            errors.add(new FieldError("env", "env-limit", "A profile can have at most " + MAX_ENV_ENTRIES + " environment entries."));
        }
        var seen = new ArrayList<String>();
        var resolved = new ArrayList<Entry>();
        for (int i = 0; i < writes.size(); i++) {
            Write w = writes.get(i);
            String key = w.key();
            String keyField = "env[" + i + "].key";
            if (validKey(key)) {
                String folded = key.toUpperCase(Locale.ROOT);
                if (seen.contains(folded)) {
                    errors.add(new FieldError(keyField, "env-key-duplicate", key + " appears more than once (keys ignore case)."));
                }
                seen.add(folded);
                String reason = reservedKeyReason(key, base);
                if (reason != null) {
                    errors.add(new FieldError(keyField, "env-key-reserved", reason));
                }
            } else {
                errors.add(new FieldError(keyField, "env-key-invalid", "Use letters, digits and underscores, starting with a letter or underscore (at most 128)."));
            }
            switch (w.kind()) {
                case "set" -> {
                    String value = w.value();
                    if (value.indexOf('\0') >= 0 || value.getBytes(StandardCharsets.UTF_8).length > MAX_VALUE_BYTES) {
                        errors.add(new FieldError("env[" + i + "].value", "env-value-invalid", "Values cannot contain NUL characters or exceed 32 KiB."));
                    } else if (value.equals(MASK)) {
                        errors.add(new FieldError("env[" + i + "].value", "env-value-placeholder", "The masked placeholder cannot be saved; keep the saved value instead."));
                    }
                    resolved.add(new Entry(key, value));
                }
                case "unset" -> resolved.add(new Entry(key, null));
                default -> {
                    Entry previous = saved == null ? null : saved.stream()
                            .filter(e -> e.key().equalsIgnoreCase(key))
                            .findFirst()
                            .orElse(null);
                    if (previous != null) {
                        resolved.add(new Entry(key, previous.value()));
                    } else {
                        errors.add(new FieldError("env[" + i + "].kind", "env-keep-missing",
                                saved != null ? key + " has no saved entry to keep." : "keep is only valid when updating a saved entry."));
                    }
                }
            }
        }
        return resolved;
    }

    private static void checkNameShape(String name, List<FieldError> errors) {
        boolean control = name.codePoints().anyMatch(Character::isISOControl);
        if (control || name.codePointCount(0, name.length()) > MAX_NAME_CHARS) {
            errors.add(new FieldError("name", "name-invalid", "Use at most " + MAX_NAME_CHARS + " characters and no control characters."));
        }
    }

    private static boolean nameTaken(String name, String base, List<Meta> existing,
            String selfId) {
        String folded = fold(name);
        return existing.stream().anyMatch(p -> p.baseProvider().equals(base) && !p.id().equals(selfId) && fold(p.name()).equals(folded));
    }

    static String validateName(String raw, String base, List<Meta> existing,
            String selfId, List<FieldError> errors) {
        String name = SetContentRules.trimUnicode(raw);
        if (name.isEmpty()) {
            errors.add(new FieldError("name", "name-blank", "Enter a profile name."));
            return name;
        }
        checkNameShape(name, errors);
        if (fold(name).equals(fold(DEFAULT_NAME))) {
            errors.add(new FieldError("name", "name-reserved", "Default names the original configuration; choose another name."));
        } else if (nameTaken(name, base, existing, selfId)) {
            errors.add(new FieldError("name", "name-duplicate", "Another profile for this provider already uses this name."));
        }
        return name;
    }

    static void checkDefaultNameConflict(String name, String defaultName, List<FieldError> errors) {
        if (defaultName != null && fold(defaultName).equals(fold(name)) && errors.stream().noneMatch(e -> e.field().equals("name"))) {
            errors.add(new FieldError("name", "name-duplicate", "The Default configuration of this provider already uses this name."));
        }
    }

    /** {@code validate_default_name}: null for an unrenamed Default. */
    static String validateDefaultName(String raw, String base, List<Meta> existing,
            List<FieldError> errors) {
        if (unrenamedDefault(raw)) {
            return null;
        }
        String name = SetContentRules.trimUnicode(raw);
        checkNameShape(name, errors);
        if (nameTaken(name, base, existing, null)) {
            errors.add(new FieldError("name", "name-duplicate", "A profile for this provider already uses this name."));
        }
        return name;
    }

    // ---- remote compatibility (remote.rs) -----------------------------------------------------

    private static List<String> folderKeys(List<Entry> entries) {
        return entries.stream()
                      .filter(Entry::set)
                      .map(Entry::key)
                      .filter(ProviderService::isFolderKey)
                      .toList();
    }

    static boolean migrationRule(List<Entry> entries, boolean isDefault) {
        return folderKeys(entries).isEmpty() && (!isDefault || !entries.isEmpty());
    }

    /** {@code classify}: null = compatible, else [reason, keys]. */
    static Object[] classify(Boolean choice, List<Entry> entries, boolean isDefault) {
        List<String> keys = folderKeys(entries);
        if (!keys.isEmpty()) {
            return new Object[] {ACCOUNT_FOLDER, keys};
        }
        boolean marked = choice != null ? choice : migrationRule(entries, isDefault);
        return marked ? null : new Object[] {NOT_MARKED, List.of()};
    }

    private static void annotate(Map<String, Object> row, Object[] compat) {
        row.put("remoteCompatible", compat == null);
        if (compat != null) {
            var inc = new LinkedHashMap<String, Object>();
            inc.put("reason", compat[0]);
            inc.put("keys", compat[1]);
            row.put("remoteIncompatibility", inc);
        }
    }

    static boolean addsCredential(List<Entry> saved, List<Entry> next) {
        for (String key : CREDENTIAL_KEYS) {
            boolean inNext = next.stream().anyMatch(e -> e.set() && e.key().equalsIgnoreCase(key));
            boolean inSaved = saved.stream().anyMatch(e -> e.set() && e.key().equalsIgnoreCase(key));
            if (inNext && !inSaved) {
                return true;
            }
        }
        return false;
    }

    static boolean resolveChoice(Boolean requested, Boolean current, List<Entry> entries,
            boolean isDefault, List<FieldError> errors) {
        List<String> keys = folderKeys(entries);
        if (!keys.isEmpty()) {
            if (Boolean.TRUE.equals(requested)) {
                errors.add(new FieldError("remoteCompatible", "remote-account-folder", String.join(", ", keys) + " is an account folder on this backend, so this configuration can't be used on remote machines. Turn off Use on remote machines, or remove the folder."));
            }
            return false;
        }
        if (requested != null) {
            return requested;
        }
        return current != null ? current : migrationRule(entries, isDefault);
    }

    private Boolean profileChoice(String id) {
        return choices == null ? Boolean.FALSE : choices.get("profiles").get(id);
    }

    private Boolean defaultChoice(String base) {
        return choices == null ? Boolean.FALSE : choices.get("defaults").get(base);
    }

    private void persistChoices(Map<String, Map<String, Boolean>> next) {
        var doc = new LinkedHashMap<String, Object>();
        doc.put("version", 1L);
        doc.put("profiles", next.get("profiles"));
        doc.put("defaults", next.get("defaults"));
        writeAtomic(choicesFile, Json.writePretty(doc));
        choices = next;
    }

    private static Map<String, Map<String, Boolean>> copy(Map<String, Map<String, Boolean>> c) {
        var out = new LinkedHashMap<String, Map<String, Boolean>>();
        out.put("profiles", new TreeMap<>(c.get("profiles")));
        out.put("defaults", new TreeMap<>(c.get("defaults")));
        return out;
    }

    /** {@code save_choice}: the previous choices when they changed, else null. */
    private Map<String, Map<String, Boolean>> saveChoice(boolean profile, String key, boolean marked) {
        if (choices == null) {
            throw unreadable();
        }
        var previous = copy(choices);
        var next = copy(choices);
        if (profiles != null) {
            next.get("profiles")
                .keySet()
                .removeIf(id ->
                        profiles.stream().noneMatch(p -> p.id().equals(id)) && skipped.stream().noneMatch(s -> id.equals(s.get("id"))));
        }
        next.get(profile ? "profiles" : "defaults").put(key, marked);
        if (next.equals(previous)) {
            return null;
        }
        persistChoices(next);
        return previous;
    }

    private void restoreChoices(Map<String, Map<String, Boolean>> previous) {
        if (previous != null) {
            try {
                persistChoices(previous);
            } catch (RuntimeException e) {
                LOG.warning("remote-compatible choice rollback failed: " + e);
            }
        }
    }

    private void forgetChoice(String id) {
        if (choices == null || !choices.get("profiles").containsKey(id)) {
            return;
        }
        var next = copy(choices);
        next.get("profiles").remove(id);
        try {
            persistChoices(next);
        } catch (RuntimeException e) {
            LOG.warning("remote-compatible choice cleanup failed; it is pruned at next start: " + e);
        }
    }

    // ---- storage ------------------------------------------------------------------------------

    private static void writeAtomic(Path path, String text) {
        Path parent = path.getParent();
        Path tmp = parent.resolve("."
                + path.getFileName()
                + ".tmp-"
                + ProcessHandle.current().pid()
                + "-"
                + UUID.randomUUID()
                      .toString()
                      .replace("-", ""));
        try {
            Files.createDirectories(parent);
            Files.createFile(tmp, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            Files.writeString(tmp, text);
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException ignored) {
                // best effort
            }
            throw RpcException.internal("persist provider profiles failed: " + e.getMessage());
        }
    }

    private void persist(List<Meta> next, Map<String, DefaultMeta> defs, List<String> pend) {
        var cleaned = new TreeMap<String, DefaultMeta>();
        defs.forEach((k, d) -> {
            if (!d.empty()) {
                cleaned.put(k, d);
            }
        });
        var rows = new ArrayList<Object>();
        next.forEach(m -> rows.add(m.wire()));
        rows.addAll(skipped);
        var doc = new LinkedHashMap<String, Object>();
        doc.put("version", 1L);
        doc.put("profiles", rows);
        if (!cleaned.isEmpty()) {
            var dm = new LinkedHashMap<String, Object>();
            cleaned.forEach((k, d) -> {
                var m = new LinkedHashMap<String, Object>();
                if (d.name() != null) {
                    m.put("name", d.name());
                }
                if (d.envId() != null) {
                    m.put("envId", d.envId());
                }
                dm.put(k, m);
            });
            doc.put("defaults", dm);
        }
        if (!pend.isEmpty()) {
            doc.put("pendingEnvCleanup", pend);
        }
        writeAtomic(file, Json.writePretty(doc));
        profiles = new ArrayList<>(next);
        defaults = cleaned;
        pending = new ArrayList<>(pend);
    }

    private void persist(List<Meta> next, List<String> pend) {
        persist(next, defaults, pend);
    }

    static String account(String id) {
        return "providerProfiles." + id + ".env";
    }

    @SuppressWarnings("unchecked")
    private EnvDoc loadEnv(String id) {
        String raw = secrets.load(account(id));
        if (raw == null) {
            return null;
        }
        try {
            if (Json.parse(raw) instanceof Map<?, ?> m && m.get("fingerprint") instanceof String fp && m.get("entries") instanceof List<?> list) {
                var entries = new ArrayList<Entry>();
                for (Object o : list) {
                    var e = (Map<String, Object>) o;
                    String kind = (String) e.get("kind");
                    String key = (String) e.get("key");
                    if (key == null
                            || !("set".equals(kind) || "unset".equals(kind))
                            || ("set".equals(kind) && !(e.get("value") instanceof String))) {
                        throw new IllegalArgumentException();
                    }
                    entries.add(new Entry(key,
                            "set".equals(kind) ? (String) e.get("value") : null));
                }
                return new EnvDoc(fp, entries);
            }
        } catch (RuntimeException e) {
            // unreadable
        }
        throw RpcException.internal("provider profile " + id + " environment is unreadable");
    }

    private void storeEnv(String id, EnvDoc doc) {
        try {
            secrets.store(account(id), doc.encode());
        } catch (IOException e) {
            throw RpcException.internal("store provider profile secret failed: " + e.getMessage());
        }
    }

    private void deleteEnv(String id) {
        try {
            secrets.delete(account(id));
        } catch (IOException e) {
            throw RpcException.internal("delete provider profile secret failed: " + e.getMessage());
        }
    }

    static String randomToken(int len) {
        var out = new StringBuilder();
        while (out.length() < len) {
            UUID u = UUID.randomUUID();
            long[] halves = {u.getMostSignificantBits(), u.getLeastSignificantBits()};
            for (long h : halves) {
                for (int i = 7;
                     i >= 0 && out.length() < len;
                     i--) {
                    out.append(ID_ALPHABET.charAt((int) ((h >>> (8 * i)) & 0x1f)));
                }
            }
        }
        return out.toString();
    }

    static EnvDoc fresh(List<Entry> entries) {
        return new EnvDoc("f" + randomToken(16), entries);
    }

    private static String now() {
        return DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                .withZone(ZoneOffset.UTC)
                .format(Instant.now());
    }

    // ---- rows and events ----------------------------------------------------------------------

    private static Map<String, Object> activation(int running) {
        var m = new LinkedHashMap<String, Object>();
        m.put("runningProcesses", (long) running);
        return m;
    }

    private Map<String, Object> profileJson(Meta meta, EnvDoc env) {
        var row = new LinkedHashMap<String, Object>();
        row.put("id", meta.id());
        row.put("providerRef", meta.ref());
        row.put("baseProviderId", meta.baseProvider());
        row.put("name", meta.name());
        row.put("backup", meta.backup());
        row.put("env",
                env.entries()
                   .stream()
                   .map(Entry::masked)
                   .toList());
        row.put("settingsFingerprint", env.fingerprint());
        row.put("createdAt", meta.createdAt());
        row.put("updatedAt", meta.updatedAt());
        row.put("activation", activation(liveActivation.runningProcesses(meta.id())));
        annotate(row,
                classify(profileChoice(meta.id()), env.entries(), false));
        return row;
    }

    private Map<String, Object> defaultRow(String base, String name, EnvDoc env) {
        var row = new LinkedHashMap<String, Object>();
        row.put("baseProviderId", base);
        row.put("providerRef", base);
        row.put("name", name == null ? DEFAULT_NAME : name);
        row.put("env",
                env.entries()
                   .stream()
                   .map(Entry::masked)
                   .toList());
        row.put("settingsFingerprint", env.fingerprint());
        row.put("activation", activation(liveActivation.runningProcesses(ProfileActivation.DEFAULT_KEY_PREFIX + base)));
        Object[] compat = classify(defaultChoice(base), env.entries(), true);
        row.put("remoteLaunch", compat == null ? "send" : "machine-sign-in");
        annotate(row, compat);
        return row;
    }

    /** The live-process activation registry (PROTOCOL §5.54 activation). */
    final ProfileActivation liveActivation = new ProfileActivation();

    /** The shared quota state of configurations (§5.54 "Shared quota state"). */
    final ProviderQuotaCache quotaCache = new ProviderQuotaCache(liveActivation);

    /**
     * Publishes {@code agent:updated} for an agent whose earlier-settings flag
     * flipped.
     */
    volatile BiConsumer<String, Map<String, Object>> agentUpdated = (ws, data) -> {};

    /**
     * {@code register_profile_process} / {@code register_default_process}: a
     * provider process for {@code agentId} started under {@code reference}
     * with {@code fingerprint} ("" for a Default configuration without saved
     * overrides). Returns the lease release (run when the process is torn
     * down), or null when the reference is not tracked.
     */
    Runnable registerProcess(String workspaceId, String agentId, String reference,
            String fingerprint) {
        Object[] reg = liveActivation.register(workspaceId, agentId, reference, fingerprint);
        if (reg == null) {
            return null;
        }
        publishActivationChanges((Changes) reg[1]);
        long token = (Long) reg[0];
        var released = new AtomicBoolean();
        return () -> {
            if (released.compareAndSet(false, true)) {
                publishActivationChanges(liveActivation.unregister(agentId, token));
            }
        };
    }

    /**
     * {@code publish_activation_changes}: one {@code
     * providers:profiles-changed} ({@code activation}, or {@code
     * default-activation} for a Default configuration) per saved profile whose
     * count moved, and one {@code agent:updated} per agent whose flag flipped.
     */
    void publishActivationChanges(Changes changes) {
        if (changes == null || changes.isEmpty()) {
            return;
        }
        List<Meta> saved;
        synchronized (mutation) {
            saved = profiles == null ? List.of() : List.copyOf(profiles);
        }
        for (String profileId : changes.profiles()) {
            String base = ProfileActivation.defaultBaseOf(profileId);
            var data = new LinkedHashMap<String, Object>();
            if (base != null) {
                data.put("revision", revision.incrementAndGet());
                data.put("change", "default-activation");
                data.put("baseProviderId", base);
                publish(data, null, null);
                continue;
            }
            if (saved.stream().noneMatch(m -> m.id().equals(profileId))) {
                continue;
            }
            data.put("revision", revision.incrementAndGet());
            data.put("change", "activation");
            data.put("profileId", profileId);
            publish(data, null, null);
        }
        for (var flip : changes.agents()) {
            var data = new LinkedHashMap<String, Object>();
            data.put("agentId", flip.agentId());
            data.put("usingEarlierProfileSettings", flip.usingEarlier());
            agentUpdated.accept(flip.workspaceId(), data);
        }
    }

    private void publish(Map<String, Object> data, Map<String, Object> summary, Boolean envChanged) {
        if (summary != null) {
            data.put("profile", summary);
        }
        if (envChanged != null) {
            data.put("envChanged", envChanged);
        }
        events.publish("providers:profiles-changed", "", data);
    }

    private EnvDoc loadDefaultEnv(DefaultMeta saved) {
        if (saved == null || saved.envId() == null) {
            return EnvDoc.EMPTY;
        }
        EnvDoc doc = loadEnv(saved.envId());
        if (doc == null) {
            LOG.warning("a Default configuration environment is missing; launches fail until it is saved again");
        }
        return doc == null ? EnvDoc.EMPTY : doc;
    }

    // ---- providers.catalog --------------------------------------------------------------------

    /** {@code provider_row}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> catalogRow(Map<String, Object> p) {
        var row = new LinkedHashMap<String, Object>();
        row.put("id", p.get("id"));
        row.put("supportsFastMode", p.get("fastModeConfigId") != null);
        if (!((List<Object>) p.get("legacyAliases")).isEmpty()) {
            row.put("legacyAliases", p.get("legacyAliases"));
        }
        row.put("displayName", p.get("displayName"));
        row.put("shortName", p.get("shortName"));
        row.put("command", p.get("command"));
        row.put("canBeDisabled", p.get("canBeDisabled"));
        row.put("supportsTestPrompt", p.get("supportsTestPrompt"));
        row.put("supportsProfiles", p.get("profile") != null);
        for (String k : List.of("loginCommandHint", "npxLoginCommandHint", "loginDocsUrl",
                "authErrorPatterns", "requiresEnvVar", "requiresFeatureCode")) {
            if (p.get(k) != null) {
                row.put(k, p.get(k));
            }
        }
        row.put("visible", gatedReason(p) == null);
        return row;
    }

    /** {@code gated_reason}. */
    static String gatedReason(Map<String, Object> p) {
        if (p.get("requiresEnvVar") instanceof String var && System.getenv(var) == null) {
            return "requires env var " + var;
        }
        if (p.get("requiresFeatureCode") instanceof String code) {
            return "requires feature code " + code;
        }
        return null;
    }

    Map<String, Object> catalog() {
        var out = new LinkedHashMap<String, Object>();
        out.put("providers",
                PROVIDERS.stream()
                         .map(ProviderService::catalogRow)
                         .toList());
        synchronized (mutation) {
            var rows = new ArrayList<Object>();
            for (Meta meta : profiles == null ? List.<Meta>of() : profiles) {
                var row = meta.summary();
                try {
                    EnvDoc env = loadEnv(meta.id());
                    annotate(
                            row,
                            classify(
                                    profileChoice(meta.id()),
                                    env == null ? List.of() : env.entries(),
                                    false));
                } catch (RpcException e) {
                    LOG.warning("catalog: profile environment unreadable; remote compatibility omitted: " + meta.id());
                }
                rows.add(row);
            }
            out.put("profiles", rows);
            if (profiles != null) {
                var launch = new LinkedHashMap<String, Object>();
                for (String base : PROFILE_BASES) {
                    String value;
                    try {
                        EnvDoc env = loadDefaultEnv(defaults.get(base));
                        value = classify(defaultChoice(base), env.entries(), true) == null ? "send" : "machine-sign-in";
                    } catch (RpcException e) {
                        value = "refused";
                    }
                    launch.put(base, value);
                }
                out.put("defaultRemoteLaunch", launch);
                var names = new LinkedHashMap<String, Object>();
                defaults.forEach((base, d) -> {
                    if (d.name() != null) {
                        names.put(base, d.name());
                    }
                });
                if (!names.isEmpty()) {
                    out.put("defaultNames", names);
                }
            }
        }
        return out;
    }

    // ---- providers.profiles.* -----------------------------------------------------------------

    Map<String, Object> list(String base) {
        synchronized (mutation) {
            var rows = new ArrayList<Object>();
            for (Meta meta : profilesOrThrow()) {
                if (base == null || meta.baseProvider().equals(base)) {
                    EnvDoc env = loadEnv(meta.id());
                    rows.add(profileJson(meta, env == null ? EnvDoc.EMPTY : env));
                }
            }
            var defs = new ArrayList<Object>();
            for (String b : PROFILE_BASES) {
                if (base == null || base.equals(b)) {
                    DefaultMeta saved = defaults.get(b);
                    defs.add(defaultRow(b, saved == null ? null : saved.name(),
                            loadDefaultEnv(saved)));
                }
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("profiles", rows);
            out.put("defaults", defs);
            out.put("revision", revision.get());
            return out;
        }
    }

    private String mintId(String prefix, List<Meta> existing, boolean checkDefaults) {
        while (true) {
            String candidate = prefix + randomToken(12);
            if (existing.stream().noneMatch(p -> p.id().equals(candidate))
                    && !pending.contains(candidate)
                    && skipped.stream().noneMatch(s -> candidate.equals(s.get("id")))
                    && (!checkDefaults || defaults.values()
                            .stream()
                            .noneMatch(d -> candidate.equals(d.envId())))) {
                return candidate;
            }
        }
    }

    Map<String, Object> create(Map<String, Object> params) {
        String base = optString(params, "baseProviderId");
        if (base == null) {
            throw invalid("missing required param: baseProviderId");
        }
        String rawName = optString(params, "name");
        if (rawName == null) {
            throw invalid("missing required param: name");
        }
        List<Write> writes = optEnv(params);
        if (writes == null) {
            writes = List.of();
        }
        boolean backup = Boolean.TRUE.equals(optBool(params, "backup"));
        Boolean remoteRequested = optBool(params, "remoteCompatible");
        synchronized (mutation) {
            List<Meta> existing = profilesOrThrow();
            var errors = new ArrayList<FieldError>();
            if (!PROFILE_BASES.contains(base)) {
                errors.add(new FieldError("baseProviderId", "base-provider-unsupported", base + " does not support profiles."));
            } else if (existing.stream()
                               .filter(p -> p.baseProvider().equals(base))
                               .count()
                    >= MAX_PROFILES_PER_BASE) {
                errors.add(new FieldError("baseProviderId", "profile-limit", "A provider can have at most " + MAX_PROFILES_PER_BASE + " profiles."));
            }
            String name = validateName(rawName, base, existing, null, errors);
            DefaultMeta d = defaults.get(base);
            checkDefaultNameConflict(name, d == null ? null : d.name(),
                    errors);
            List<Entry> entries = validateEnv(writes, base, null, errors);
            boolean marked = resolveChoice(remoteRequested, null, entries, false, errors);
            if (!errors.isEmpty()) {
                throw fieldErrors(errors);
            }
            List<String> pend = pending;
            String id = mintId("p", existing, false);
            String now = now();
            var meta = new Meta(id, base, name, now, now, backup);
            EnvDoc env = fresh(entries);
            try {
                saveChoice(true, id, marked);
            } catch (RpcException e) {
                if (remoteRequested != null) {
                    throw e;
                }
            }
            var before = new ArrayList<>(existing);
            var journaled = new ArrayList<>(pend);
            journaled.add(id);
            persist(before, journaled);
            try {
                storeEnv(id, env);
            } catch (RpcException e) {
                try {
                    persist(before, pend);
                } catch (RpcException ignored) {
                    LOG.warning("provider profile journal rollback failed");
                }
                throw e;
            }
            var after = new ArrayList<>(before);
            after.add(meta);
            try {
                persist(after, pend);
            } catch (RpcException e) {
                try {
                    deleteEnv(id);
                } catch (RpcException ignored) {
                    LOG.warning("provider profile secret rollback failed; it is removed at next start");
                }
                throw e;
            }
            long rev = revision.incrementAndGet();
            var data = new LinkedHashMap<String, Object>();
            data.put("revision", rev);
            data.put("change", "created");
            data.put("profileId", id);
            publish(data, meta.summary(), null);
            var out = new LinkedHashMap<String, Object>();
            out.put("profile", profileJson(meta, env));
            out.put("revision", rev);
            return out;
        }
    }

    Map<String, Object> update(String profileId, Map<String, Object> params) {
        String rawName = optString(params, "name");
        List<Write> writes = optEnv(params);
        Boolean backup = optBool(params, "backup");
        Boolean remoteRequested = optBool(params, "remoteCompatible");
        synchronized (mutation) {
            List<Meta> existing = profilesOrThrow();
            int index = -1;
            for (int i = 0; i < existing.size(); i++) {
                if (existing.get(i)
                            .id()
                            .equals(profileId)) {
                    index = i;
                }
            }
            if (index < 0) {
                throw notFound(profileId);
            }
            Meta current = existing.get(index);
            EnvDoc saved = loadEnv(profileId);
            EnvDoc savedDoc = saved == null ? EnvDoc.EMPTY : saved;
            var errors = new ArrayList<FieldError>();
            String name = null;
            if (rawName != null) {
                name = validateName(rawName, current.baseProvider(), existing, profileId, errors);
                DefaultMeta d = defaults.get(current.baseProvider());
                checkDefaultNameConflict(name, d == null ? null : d.name(),
                        errors);
            }
            List<Entry> entries = writes == null ? null : validateEnv(writes, current.baseProvider(), savedDoc.entries(), errors);
            if (remoteRequested != null && choices == null) {
                throw unreadable();
            }
            Boolean stored = profileChoice(profileId);
            boolean currentMarked = stored != null ? stored : migrationRule(savedDoc.entries(), false);
            List<Entry> finalEntries = entries != null ? entries : savedDoc.entries();
            boolean marked = resolveChoice(remoteRequested, currentMarked, finalEntries, false, errors);
            if (!errors.isEmpty()) {
                throw fieldErrors(errors);
            }
            boolean remoteChanged = (stored != null ? stored : migrationRule(finalEntries, false)) != marked;
            boolean envChanged = entries != null && (!entries.equals(savedDoc.entries()) || saved == null);
            boolean nameChanged = name != null && !name.equals(current.name());
            boolean backupChanged = backup != null && backup != current.backup();
            if (!envChanged
                    && !nameChanged
                    && !backupChanged
                    && !remoteChanged) {
                var out = new LinkedHashMap<String, Object>();
                out.put("profile", profileJson(current, savedDoc));
                out.put("revision", revision.get());
                var act = activation(liveActivation.runningProcesses(profileId));
                act.put("envChanged", false);
                out.put("activation", reorderActivation(act));
                return out;
            }
            var previousChoices = remoteChanged ? saveChoice(true, profileId, marked) : null;
            EnvDoc env = savedDoc;
            if (envChanged) {
                env = fresh(entries);
                try {
                    storeEnv(profileId, env);
                } catch (RpcException e) {
                    restoreChoices(previousChoices);
                    throw e;
                }
            }
            var meta = new Meta(
                    current.id(),
                    current.baseProvider(),
                    name != null ? name : current.name(),
                    current.createdAt(),
                    now(),
                    backup != null ? backup : current.backup());
            var after = new ArrayList<>(existing);
            after.set(index, meta);
            try {
                persist(after, pending);
            } catch (RpcException e) {
                restoreChoices(previousChoices);
                if (envChanged) {
                    try {
                        if (saved != null) {
                            storeEnv(profileId, saved);
                        } else {
                            deleteEnv(profileId);
                        }
                    } catch (RpcException ignored) {
                        LOG.warning("provider profile env rollback failed");
                    }
                }
                throw e;
            }
            // Running processes keep the settings they started with; only the saved fingerprint moves.
            var activationChanges = envChanged ? liveActivation.savedChanged(profileId, env.fingerprint()) : null;
            // Every saved edit resets the shared quota state before anyone reads the new revision.
            quotaCache.forget(meta.ref());
            long rev = revision.incrementAndGet();
            var data = new LinkedHashMap<String, Object>();
            data.put("revision", rev);
            data.put("change", "updated");
            data.put("profileId", profileId);
            publish(data, meta.summary(), envChanged);
            publishActivationChanges(activationChanges);
            var out = new LinkedHashMap<String, Object>();
            out.put("profile", profileJson(meta, env));
            out.put("revision", rev);
            var act = new LinkedHashMap<String, Object>();
            act.put("envChanged", envChanged);
            act.put("runningProcesses", (long) liveActivation.runningProcesses(profileId));
            out.put("activation", act);
            return out;
        }
    }

    /** {@code {envChanged, runningProcesses}} in serde order. */
    private static Map<String, Object> reorderActivation(Map<String, Object> act) {
        var out = new LinkedHashMap<String, Object>();
        out.put("envChanged", act.get("envChanged"));
        out.put("runningProcesses", act.get("runningProcesses"));
        return out;
    }

    /** The user-tier and built-in specialist definitions (delete blocking). */
    private Supplier<List<?>> specialistDefinitions = List::of;

    public void useSpecialists(SpecialistService specialists) {
        this.specialistDefinitions = () -> specialists.listRaw(null).get("specialists") instanceof List<?> l ? l : List.of();
    }

    /**
     * {@code in_use_reasons}: saved settings that explicitly select {@code
     * reference} — the default provider, a specialist's coding agent, or one
     * of its model options.
     */
    static List<Object> inUseReasons(String reference, String defaultProvider, List<?> specialists) {
        var reasons = new ArrayList<Object>();
        if (defaultProvider != null && SetContentRules.trimUnicode(defaultProvider).equals(reference)) {
            reasons.add(Map.of("kind", "defaultProvider"));
        }
        for (Object o : specialists) {
            if (!(o instanceof Map<?, ?> def)) {
                continue;
            }
            String id = def.get("id") instanceof String v ? v : "";
            String source = def.get("source") instanceof String v ? v : "";
            if (def.get("codingAgent") instanceof String agent && SetContentRules.trimUnicode(agent).equals(reference)) {
                var r = new LinkedHashMap<String, Object>();
                r.put("kind", "specialistProvider");
                r.put("specialistId", id);
                r.put("source", source);
                reasons.add(r);
            }
            if (def.get("modelOptions") instanceof List<?> options) {
                for (int i = 0; i < options.size(); i++) {
                    if (options.get(i) instanceof Map<?, ?> option && option.get("provider") instanceof String provider && SetContentRules.trimUnicode(provider).equals(reference)) {
                        var r = new LinkedHashMap<String, Object>();
                        r.put("kind", "specialistModelOption");
                        r.put("specialistId", id);
                        r.put("source", source);
                        r.put("index", (long) i);
                        reasons.add(r);
                    }
                }
            }
        }
        return reasons;
    }

    Map<String, Object> delete(String profileId) {
        synchronized (mutation) {
            List<Meta> existing = profilesOrThrow();
            Meta meta = existing.stream()
                                .filter(p -> p.id().equals(profileId))
                                .findFirst()
                                .orElseThrow(() -> notFound(profileId));
            String reference = meta.ref();
            String defaultProvider = settings != null && settings.effective("model.defaultProvider") instanceof String s
                    ? s
                    : null;
            List<Object> reasons = inUseReasons(reference, defaultProvider, specialistDefinitions.get());
            if (!reasons.isEmpty()) {
                var data = new LinkedHashMap<String, Object>();
                data.put("code", "provider-profile-in-use");
                data.put("inUse", reasons);
                throw profileError(false, "invalid params: provider profile " + meta.name() + " is still selected by saved settings", data);
            }
            var remaining = existing.stream()
                                    .filter(p -> !p.id().equals(profileId))
                                    .toList();
            var pend = new ArrayList<>(pending);
            pend.add(profileId);
            persist(remaining, pend);
            try {
                deleteEnv(profileId);
                pend.remove(profileId);
                try {
                    persist(remaining, pend);
                } catch (RpcException e) {
                    LOG.warning("provider profile cleanup journal update failed: " + e.detail());
                }
            } catch (RpcException e) {
                LOG.warning("provider profile secret delete failed; it is removed at next start: " + profileId);
            }
            forgetChoice(profileId);
            var activationChanges = liveActivation.savedChanged(profileId, null);
            quotaCache.forget(reference);
            long rev = revision.incrementAndGet();
            var data = new LinkedHashMap<String, Object>();
            data.put("revision", rev);
            data.put("change", "deleted");
            data.put("profileId", profileId);
            publish(data, null, null);
            publishActivationChanges(activationChanges);
            if (settings != null) {
                settings.pruneProviderReference(reference);
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("profileId", profileId);
            out.put("revision", rev);
            return out;
        }
    }

    Map<String, Object> reorder(Map<String, Object> params) {
        String base = optString(params, "baseProviderId");
        if (base == null) {
            throw invalid("missing required param: baseProviderId");
        }
        if (!params.containsKey("profileIds")) {
            throw invalid("missing required param: profileIds");
        }
        if (!(params.get("profileIds") instanceof List<?> rawIds)) {
            throw invalid("profileIds must be an array");
        }
        var ids = new ArrayList<String>();
        for (int i = 0; i < rawIds.size(); i++) {
            if (!(rawIds.get(i) instanceof String s)) {
                throw invalid("profileIds[" + i + "] must be a string");
            }
            ids.add(s);
        }
        synchronized (mutation) {
            List<Meta> existing = profilesOrThrow();
            var errors = new ArrayList<FieldError>();
            if (!PROFILE_BASES.contains(base)) {
                errors.add(new FieldError("baseProviderId", "base-provider-unsupported", base + " does not support profiles."));
                throw fieldErrors(errors);
            }
            var seen = new HashSet<String>();
            for (int i = 0; i < ids.size(); i++) {
                String id = ids.get(i);
                String field = "profileIds[" + i + "]";
                if (!seen.add(id)) {
                    errors.add(new FieldError(field, "profile-order-duplicate", id + " appears more than once."));
                } else if (existing.stream().noneMatch(p -> p.id().equals(id) && p.baseProvider().equals(base))) {
                    errors.add(new FieldError(field, "profile-order-unknown", id + " is not a saved " + base + " profile."));
                }
            }
            long missing = existing.stream()
                                   .filter(p -> p.baseProvider().equals(base) && !seen.contains(p.id()))
                                   .count();
            if (missing > 0) {
                errors.add(new FieldError("profileIds", "profile-order-incomplete", "List every saved " + base + " profile exactly once (" + missing + " missing)."));
            }
            if (!errors.isEmpty()) {
                throw fieldErrors(errors);
            }
            var ordered = ids.stream()
                             .map(id -> existing.stream()
                                                .filter(p -> p.id().equals(id))
                                                .findFirst()
                                                .orElseThrow())
                             .iterator();
            var after = new ArrayList<Meta>();
            for (Meta p : existing) {
                after.add(p.baseProvider().equals(base) ? ordered.next() : p);
            }
            var rows = new ArrayList<Object>();
            for (Meta meta : after) {
                if (meta.baseProvider().equals(base)) {
                    EnvDoc env = loadEnv(meta.id());
                    rows.add(profileJson(meta, env == null ? EnvDoc.EMPTY : env));
                }
            }
            persist(after, pending);
            long rev = revision.incrementAndGet();
            var data = new LinkedHashMap<String, Object>();
            data.put("revision", rev);
            data.put("change", "reordered");
            data.put("baseProviderId", base);
            publish(data, null, null);
            var out = new LinkedHashMap<String, Object>();
            out.put("profiles", rows);
            out.put("revision", rev);
            return out;
        }
    }

    Map<String, Object> updateDefault(Map<String, Object> params) {
        String baseParam = optString(params, "baseProviderId");
        if (baseParam == null) {
            throw invalid("missing required param: baseProviderId");
        }
        String rawName = optString(params, "name");
        List<Write> writes = optEnv(params);
        Boolean remoteRequested = optBool(params, "remoteCompatible");
        synchronized (mutation) {
            List<Meta> existing = profilesOrThrow();
            var defs = new TreeMap<>(defaults);
            if (!PROFILE_BASES.contains(baseParam)) {
                throw fieldErrors(List.of(new FieldError("baseProviderId", "base-provider-unsupported", baseParam + " does not support profiles.")));
            }
            String base = baseParam;
            DefaultMeta current = defs.getOrDefault(base, new DefaultMeta(null, null));
            EnvDoc savedDoc = loadDefaultEnv(current);
            var errors = new ArrayList<FieldError>();
            boolean nameGiven = rawName != null;
            String name = nameGiven ? validateDefaultName(rawName, base, existing, errors) : null;
            List<Entry> entries = writes == null ? null : validateEnv(writes, base, savedDoc.entries(), errors);
            if (remoteRequested != null && choices == null) {
                throw unreadable();
            }
            Boolean stored = defaultChoice(base);
            boolean currentMarked = stored != null ? stored : migrationRule(savedDoc.entries(), true);
            List<Entry> nextEntries = entries != null ? entries : savedDoc.entries();
            boolean autoMark = remoteRequested == null
                    && addsCredential(savedDoc.entries(), nextEntries)
                    && classify(true, nextEntries, true) == null
                    && choices != null;
            boolean marked = resolveChoice(remoteRequested != null ? remoteRequested : autoMark ? Boolean.TRUE : null,
                    currentMarked, nextEntries, true, errors);
            if (!errors.isEmpty()) {
                throw fieldErrors(errors);
            }
            boolean remoteChanged = (stored != null ? stored : migrationRule(nextEntries, true)) != marked;
            boolean savedMissing = current.envId() != null && savedDoc.fingerprint().isEmpty();
            boolean envChanged = entries != null && (!entries.equals(savedDoc.entries()) || savedMissing);
            boolean nameChanged = nameGiven && !Objects.equals(name, current.name());
            if (!envChanged && !nameChanged && !remoteChanged) {
                var out = new LinkedHashMap<String, Object>();
                out.put("defaultConfig", defaultRow(base, current.name(), savedDoc));
                out.put("revision", revision.get());
                var act = new LinkedHashMap<String, Object>();
                act.put("envChanged", false);
                act.put("runningProcesses", (long) liveActivation.runningProcesses(ProfileActivation.DEFAULT_KEY_PREFIX + base));
                out.put("activation", act);
                return out;
            }
            String nextName = nameGiven ? name : current.name();
            String nextEnvId = current.envId();
            EnvDoc env = savedDoc;
            List<String> pend = new ArrayList<>(pending);
            String newSecret = null;
            if (envChanged) {
                if (entries.isEmpty()) {
                    nextEnvId = null;
                    env = EnvDoc.EMPTY;
                } else {
                    EnvDoc doc = fresh(entries);
                    String id = mintId("d", existing, true);
                    var journaled = new ArrayList<>(pend);
                    journaled.add(id);
                    if (current.envId() != null) {
                        journaled.add(current.envId());
                    }
                    persist(existing, journaled);
                    try {
                        storeEnv(id, doc);
                    } catch (RpcException e) {
                        try {
                            persist(existing, pend);
                        } catch (RpcException ignored) {
                            LOG.warning("provider default journal rollback failed");
                        }
                        throw e;
                    }
                    newSecret = id;
                    nextEnvId = id;
                    env = doc;
                }
            }
            List<String> journal = new ArrayList<>(pending);
            if (envChanged && newSecret == null && current.envId() != null) {
                journal.add(current.envId());
            }
            defs.put(base, new DefaultMeta(nextName, nextEnvId));
            Map<String, Map<String, Boolean>> previousChoices = null;
            if (remoteChanged) {
                try {
                    previousChoices = saveChoice(false, base, marked);
                } catch (RpcException e) {
                    if (newSecret != null) {
                        try {
                            deleteEnv(newSecret);
                        } catch (RpcException ignored) {
                            LOG.warning("provider default secret rollback failed; it is removed at next start");
                        }
                    }
                    throw e;
                }
            }
            try {
                persist(existing, defs, journal);
            } catch (RpcException e) {
                restoreChoices(previousChoices);
                if (newSecret != null) {
                    try {
                        deleteEnv(newSecret);
                    } catch (RpcException ignored) {
                        LOG.warning("provider default secret rollback failed; it is removed at next start");
                    }
                }
                throw e;
            }
            if (envChanged) {
                var remaining = new ArrayList<>(journal);
                if (newSecret != null) {
                    remaining.remove(newSecret);
                }
                if (current.envId() != null) {
                    try {
                        deleteEnv(current.envId());
                        remaining.remove(current.envId());
                    } catch (RpcException e) {
                        LOG.warning("previous provider default secret delete failed; it is removed at next start");
                    }
                }
                try {
                    persist(existing, defs, remaining);
                } catch (RpcException e) {
                    LOG.warning("provider default cleanup journal update failed");
                }
            }
            String key = ProfileActivation.DEFAULT_KEY_PREFIX + base;
            var activationChanges = envChanged ? liveActivation.savedChanged(key, env.fingerprint()) : null;
            quotaCache.forget(base);
            long rev = revision.incrementAndGet();
            var data = new LinkedHashMap<String, Object>();
            data.put("revision", rev);
            data.put("change", "default-updated");
            data.put("baseProviderId", base);
            publish(data, null, envChanged);
            publishActivationChanges(activationChanges);
            var out = new LinkedHashMap<String, Object>();
            out.put("defaultConfig", defaultRow(base, nextName, env));
            out.put("revision", rev);
            var act = new LinkedHashMap<String, Object>();
            act.put("envChanged", envChanged);
            act.put("runningProcesses", (long) liveActivation.runningProcesses(key));
            out.put("activation", act);
            return out;
        }
    }

    private volatile Predicate<String> disabled = id -> false;

    /** The provider enablement check (AgentService.providerDisabled). */
    public void useEnablement(Predicate<String> disabled) {
        this.disabled = disabled;
    }

    /**
     * {@code replacement_required}: the structured refusal of an unselectable
     * reference.
     */
    static RpcException replacementRequired(String reference, String reason) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "provider-profile-replacement-required");
        data.put("providerRef", reference);
        data.put("reason", reason);
        return new RpcException(RpcException.INVALID_PARAMS, "invalid params: " + ("provider-disabled".equals(reason) ? "the selected profile's provider is disabled" : "the selected provider profile is no longer available") + "; choose another model to continue",
                data);
    }

    /**
     * {@code provider_replacement_reason_in}: null for a bare id or a
     * selectable reference.
     */
    String replacementReason(String reference) {
        if (reference == null || !reference.contains("@")) {
            return null;
        }
        if (!hasReference(reference)) {
            return "profile-missing";
        }
        return disabled.test(reference.substring(0, reference.indexOf('@'))) ? "provider-disabled" : null;
    }

    /** {@code ensure_provider_ref_selectable}. */
    void ensureSelectable(String reference) {
        String reason = replacementReason(reference);
        if (reason != null) {
            throw replacementRequired(reference, reason);
        }
    }

    /**
     * {@code resolve_profile_env}: the overlay a new process for {@code
     * reference} runs with, or null. A bare id is the Default configuration
     * (null when it saves no environment); an unknown qualified reference is
     * replacement-required; an unreadable environment fails closed. Reserved
     * keys are dropped even if the stored document was edited outside the
     * daemon. {@code home} expands a leading {@code ~} of account folders (null
     * for a remote launch: the machine expands it against its own home).
     */
    ProfileEnv resolveProfileEnv(String reference, Path home) {
        if (reference == null) {
            return null;
        }
        String base;
        EnvDoc doc;
        if (!reference.contains("@")) {
            if (!PROFILE_BASES.contains(reference)) {
                return null;
            }
            base = reference;
            DefaultMeta saved;
            synchronized (mutation) {
                saved = defaults.get(base);
            }
            if (saved == null || saved.envId() == null) {
                return null;
            }
            doc = loadEnv(saved.envId());
            if (doc == null) {
                throw RpcException.internal("the " + base + " Default configuration environment is unavailable");
            }
        } else {
            if (!hasReference(reference)) {
                throw replacementRequired(reference, "profile-missing");
            }
            base = reference.substring(0, reference.indexOf('@'));
            doc = loadEnv(reference.substring(reference.indexOf('@') + 1));
            if (doc == null) {
                throw RpcException.internal("provider profile " + reference + " environment is unavailable");
            }
        }
        var entries = new ArrayList<ProfileEnv.Entry>();
        for (Entry e : doc.entries()) {
            if (reservedKeyReason(e.key(), base) != null) {
                continue;
            }
            entries.add(new ProfileEnv.Entry(e.key(),
                    e.set() ? ProfileEnv.expandAccountDir(e.key(), e.value(), home) : null));
        }
        return new ProfileEnv(reference, doc.fingerprint(), entries);
    }

    /**
     * {@code resolve_profile_env} for a local launch: account folders expand
     * against the daemon's home.
     */
    ProfileEnv resolveLocalProfileEnv(String reference) {
        return resolveProfileEnv(reference, PathUtils.homeDir());
    }

    /**
     * {@code resolve_remote_profile_env}: the selection gate, then the
     * unexpanded overlay.
     */
    ProfileEnv resolveRemoteProfileEnv(String reference) {
        ensureSelectable(reference);
        return resolveProfileEnv(reference, null);
    }

    /**
     * {@code RemoteLaunchPlan}: the overlay a remote launch sends (null: none),
     * and whether it runs on the machine's own sign-in.
     */
    record RemotePlan(ProfileEnv env, boolean machineSignIn) {}

    /**
     * {@code remote_launch_plan}: what a remote launch of {@code reference}
     * sends, or the refusal {@code profile-not-remote-compatible}. On a machine
     * an unmarked Default runs on the machine's own sign-in; on a cloud machine
     * (no sign-in of its own) it is refused. On an orchestrator every
     * configuration counts as marked.
     */
    RemotePlan remoteLaunchPlan(String reference, boolean cloud) {
        if (reference == null || !(reference.contains("@") || PROFILE_BASES.contains(reference))) {
            return new RemotePlan(null, false);
        }
        boolean isDefault = !reference.contains("@");
        ProfileEnv env = resolveRemoteProfileEnv(reference);
        Boolean choice;
        synchronized (mutation) {
            choice = !DaemonMode.maySpawnProviderLocally()
                    ? Boolean.TRUE
                    : isDefault ? defaultChoice(reference) : profileChoice(reference.substring(reference.indexOf('@') + 1));
        }
        var entries = env == null ? List.<Entry>of() : env.entries()
                .stream()
                .map(
                        e -> new Entry(e.key(), e.value() == null ? null : ""))
                .toList();
        Object[] compat = classify(choice, entries, isDefault);
        if (compat == null) {
            return new RemotePlan(env, isDefault && env == null);
        }
        if (isDefault && !cloud) {
            return new RemotePlan(null, true);
        }
        throw notRemoteCompatible(reference, (String) compat[0],
                (List<?>) compat[1]);
    }

    /** {@code not_remote_compatible_error}. */
    private RpcException notRemoteCompatible(String reference, String reason, List<?> keys) {
        boolean qualified = reference.contains("@");
        String base = qualified ? reference.substring(0, reference.indexOf('@')) : reference;
        String name;
        synchronized (mutation) {
            if (qualified) {
                String id = reference.substring(reference.indexOf('@') + 1);
                name = profilesOrEmpty()
                        .stream()
                        .filter(m -> m.id().equals(id) && m.baseProvider().equals(base))
                        .map(Meta::name)
                        .findFirst()
                        .orElse(reference);
            } else {
                var d = defaults.get(base);
                name = d != null && d.name() != null
                        ? d.name()
                        : DEFAULT_NAME;
            }
        }
        String display = switch (base) {
            case "claude-code" -> "Claude Code";
            case "codex" -> "Codex";
            default -> base;
        };
        String folders = String.join(", ",
                keys.stream()
                    .map(String::valueOf)
                    .toList());
        boolean folder = ACCOUNT_FOLDER.equals(reason);
        String message = qualified
                ? folder ? name + " uses an account folder (" + folders + ") that only exists on this backend, so it can't run on another machine; pick a configuration that uses an API key or token and is marked for remote machines." : name + " isn't marked for remote machines. Turn on Use on remote machines for it in Settings → Providers → " + display + ", or pick a configuration that is marked."
                : folder ? name + " uses an account folder (" + folders + ") that only exists on this backend, and E2B has no sign-in of its own; pick a profile with an API key or token that is marked for remote machines." : name + " isn't marked for remote machines, and E2B has no sign-in of its own; pick a profile with an API key or token that is marked for remote machines.";
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "profile-not-remote-compatible");
        data.put("providerRef", reference);
        data.put("name", name);
        data.put("reason", reason);
        data.put("keys", new ArrayList<Object>(keys));
        return new RpcException(RpcException.INVALID_PARAMS, message, data);
    }

    /**
     * {@code provider_profiles_auth_status_impl}: one reference, or every saved
     * profile when {@code reference} is null, each probed under its overlay in
     * parallel; rows in saved order. An unknown single reference is refused.
     */
    List<Object> profileAuthStatus(String reference, boolean force, Map<String, String> paths) {
        boolean single = reference != null;
        List<String> refs = single ? List.of(reference) : savedRefs();
        var rows = new ArrayList<Object>();
        var futures = new ArrayList<CompletableFuture<Map<String, Object>>>();
        for (String ref : refs) {
            var unknown = new LinkedHashMap<String, Object>();
            unknown.put("id", ref);
            unknown.put("authenticated", null);
            rows.add(unknown);
            ProfileEnv env;
            try {
                env = resolveLocalProfileEnv(ref);
            } catch (RpcException e) {
                if (single) {
                    throw e;
                }
                LOG.warning("provider profile auth check skipped for " + ref + ": " + e.getMessage());
                futures.add(null);
                continue;
            }
            if (env == null) {
                throw RpcException.invalidParams("invalid params: not a provider profile reference: " + ref);
            }
            if (!DaemonMode.maySpawnProviderLocally()) {
                futures.add(null);
                continue;
            }
            String override = paths.get(CompleteOnce.base(ref));
            futures.add(CompletableFuture.supplyAsync(() -> ProviderAuth.profileStatus(env, force, override), Thread::startVirtualThread));
        }
        for (int i = 0; i < futures.size(); i++) {
            if (futures.get(i) != null) {
                try {
                    rows.set(i, futures.get(i).join());
                } catch (RuntimeException e) {
                    // A failed probe stays unknown.
                }
            }
        }
        return rows;
    }

    /**
     * {@code provider_default_auth_status_impl}: the Default configurations with
     * saved overrides, each probed under its overlay ({@code authenticated:
     * null} when unresolvable).
     */
    List<Map<String, Object>> defaultAuthStatus(String providerId, boolean force, Map<String, String> paths) {
        var rows = new ArrayList<Map<String, Object>>();
        for (String base : PROFILE_BASES) {
            if (providerId != null && !providerId.equals(base)) {
                continue;
            }
            synchronized (mutation) {
                var d = defaults.get(base);
                if (d == null || d.envId() == null) {
                    continue;
                }
            }
            ProfileEnv env;
            try {
                env = resolveLocalProfileEnv(base);
            } catch (RuntimeException e) {
                LOG.warning("Default configuration auth check skipped for " + base + ": " + e.getMessage());
                env = null;
            }
            if (env == null) {
                var row = new LinkedHashMap<String, Object>();
                row.put("id", base);
                row.put("authenticated", null);
                rows.add(row);
            } else {
                rows.add(ProviderAuth.profileStatus(env, force, paths.get(base)));
            }
        }
        return rows;
    }

    /** Every saved profile reference. */
    List<String> savedRefs() {
        synchronized (mutation) {
            return profiles == null ? List.of() : profiles.stream()
                    .map(Meta::ref)
                    .toList();
        }
    }

    /**
     * The {@code backup: true} profiles of {@code base}, in saved order
     * (references).
     */
    List<String> backupRefs(String base) {
        synchronized (mutation) {
            if (profiles == null) {
                return List.of();
            }
            return profiles.stream()
                           .filter(m -> m.backup() && m.baseProvider().equals(base))
                           .map(Meta::ref)
                           .toList();
        }
    }

    /**
     * {@code readable_selection}: a bare id as is, a profile reference as
     * {@code base (Name)}, or {@code base (removed profile)}.
     */
    String readableSelection(String selection) {
        int at = selection.indexOf('@');
        if (at < 0) {
            return selection;
        }
        String base = selection.substring(0, at);
        String id = selection.substring(at + 1);
        synchronized (mutation) {
            if (profiles != null) {
                for (Meta m : profiles) {
                    if (m.id().equals(id) && m.baseProvider().equals(base)) {
                        return base + " (" + m.name() + ")";
                    }
                }
            }
        }
        return base + " (removed profile)";
    }

    /** {@code reference_not_found}. */
    static RpcException referenceNotFound(String path, String reference) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "provider-profile-not-found");
        data.put("path", path);
        data.put("providerRef", reference);
        return profileError(false, "invalid params: " + path + " names no saved provider profile: " + reference, data);
    }

    /**
     * {@code validate_settings_references}: a qualified {@code
     * model.defaultProvider}, or a qualified key of {@code
     * model.providerDefaults} / {@code providers.fastMode} whose value changes,
     * must name a saved profile. {@code storedDefaults} / {@code storedFastMode}
     * are the current maps (an unchanged entry of a deleted profile passes).
     */
    public void validateSettingsReferences(Object changes, Object storedDefaults, Object storedFastMode) {
        if (!(changes instanceof List<?> entries)) {
            return;
        }
        synchronized (mutation) {
            for (Object o : entries) {
                if (!(o instanceof Map<?, ?> entry) || !(entry.get("path") instanceof String path)) {
                    continue;
                }
                Object value = entry.get("value");
                switch (path) {
                    case "model.defaultProvider" -> {
                        if (value instanceof String v) {
                            String reference = SkillService.rustTrim(v);
                            if (reference.contains("@") && !hasReference(reference)) {
                                throw referenceNotFound(path, reference);
                            }
                        }
                    }
                    case "model.providerDefaults", "providers.fastMode" -> {
                        if (!(value instanceof Map<?, ?> map)) {
                            continue;
                        }
                        Map<?, ?> stored = ("model.providerDefaults".equals(path) ? storedDefaults : storedFastMode) instanceof Map<?, ?> m ? m : Map.of();
                        for (var e : map.entrySet()) {
                            if (!(e.getKey() instanceof String key) || !key.contains("@")) {
                                continue;
                            }
                            Object prior = stored.get(key);
                            boolean unchanged = prior != null
                                    && e.getValue() != null
                                    && ("model.providerDefaults".equals(path)
                                            ? e.getValue() instanceof String && prior.equals(e.getValue())
                                            : e.getValue() instanceof Boolean && prior.equals(e.getValue()));
                            if (!unchanged && !hasReference(key)) {
                                throw referenceNotFound(path, key);
                            }
                        }
                    }
                    default -> {}
                }
            }
        }
    }

    /** {@code has_reference}: a qualified reference to a saved profile. */
    boolean hasReference(String reference) {
        int at = reference.indexOf('@');
        if (at < 0 || profiles == null) {
            return false;
        }
        String base = reference.substring(0, at);
        String id = reference.substring(at + 1);
        return PROFILE_BASES.contains(base) && validId(id) && profiles.stream().anyMatch(m -> m.id().equals(id) && m.baseProvider().equals(base));
    }

    /**
     * {@code migrate_remote_choices} (at start): store today's rule for every
     * profile and Default with no saved remote-machine choice, and prune
     * choices of deleted profiles.
     */
    public void migrateRemoteChoices() {
        synchronized (mutation) {
            if (profiles == null || choices == null) {
                return;
            }
            var next = copy(choices);
            next.get("profiles")
                .keySet()
                .removeIf(id ->
                        profiles.stream().noneMatch(p -> p.id().equals(id)) && skipped.stream().noneMatch(s -> id.equals(s.get("id"))));
            for (Meta meta : profiles) {
                if (next.get("profiles").containsKey(meta.id())) {
                    continue;
                }
                EnvDoc env;
                try {
                    env = loadEnv(meta.id());
                } catch (RpcException e) {
                    continue;
                }
                next.get("profiles").put(
                        meta.id(),
                        migrationRule(env == null ? List.of() : env.entries(),
                                false));
            }
            for (String base : PROFILE_BASES) {
                if (next.get("defaults").containsKey(base)) {
                    continue;
                }
                EnvDoc env;
                try {
                    env = loadDefaultEnv(defaults.get(base));
                } catch (RpcException e) {
                    continue;
                }
                next.get("defaults").put(base, migrationRule(env.entries(), true));
            }
            if (!next.equals(choices) || !Files.exists(choicesFile)) {
                try {
                    persistChoices(next);
                } catch (RpcException e) {
                    LOG.warning("remote-compatible choice migration failed; reads keep today's rule: " + e.detail());
                }
            }
        }
    }

    /** Pending secrets of profiles a crash left behind are removed at start. */
    public void cleanupPending() {
        synchronized (mutation) {
            if (profiles == null || pending.isEmpty()) {
                return;
            }
            var left = new ArrayList<String>();
            for (String id : pending) {
                boolean live = profiles.stream().anyMatch(p -> p.id().equals(id)) || defaults.values()
                        .stream()
                        .anyMatch(d -> id.equals(d.envId()));
                if (live) {
                    continue;
                }
                try {
                    deleteEnv(id);
                } catch (RpcException e) {
                    left.add(id);
                }
            }
            if (!left.equals(pending)) {
                persist(profiles, left);
            }
        }
    }

    static Set<String> profileBases() {
        return Set.copyOf(PROFILE_BASES);
    }
}
