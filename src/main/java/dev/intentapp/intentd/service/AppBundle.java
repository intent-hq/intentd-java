package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AppScopes.Scopes;

/**
 * An Intent app bundle ({@code app_ops/bundle.rs}): the folder read with its
 * limits, the bundle hash, the {@code intent-app.json} manifest (version 1)
 * and the {@code intent-app.sig} signature file, the M3 features and
 * {@code permissions.scopes} included ({@link AppScopes}).
 */
final class AppBundle {
    static final String MANIFEST_FILE = "intent-app.json";
    static final String SIGNATURE_FILE = "intent-app.sig";
    static final long MAX_SIGNATURE_BYTES = 16 * 1024;
    static final int MAX_FILES = 2000;
    static final long MAX_FILE_BYTES = 16L * 1024 * 1024;
    static final long MAX_TOTAL_BYTES = 64L * 1024 * 1024;
    static final long MAX_MANIFEST_BYTES = 64 * 1024;
    static final int MAX_PATH_BYTES = 512;
    static final boolean APPS_PRIVILEGED = true;

    static final List<String> FEATURES = List.of(
            "alwaysOnTop",
            "clipboardRead",
            "clipboardWrite",
            "exec",
            "fsRead",
            "fsWrite",
            "globalShortcuts",
            "models",
            "network",
            "notifications",
            "openExternal",
            "secrets",
            "tray",
            "workspaceRead");
    static final List<String> LEVEL3_FEATURES = List.of("clipboardRead", "exec", "fsRead", "fsWrite", "network", "secrets");
    static final List<String> M3_FEATURES = List.of("clipboardRead", "clipboardWrite", "exec", "fsRead", "fsWrite", "network",
            "openExternal", "secrets", "tray");
    static final List<String> RESERVED_FEATURES = List.of("agentTasks", "mcp");

    private static final Pattern ID = Pattern.compile("^[a-z0-9](?:[a-z0-9-]{1,62})[a-z0-9]$");
    private static final Pattern SEMVER = Pattern.compile("^(0|[1-9]\\d*)\\.(0|[1-9]\\d*)\\.(0|[1-9]\\d*)(?:-((?:0|[1-9]\\d*|\\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\\.(?:0|[1-9]\\d*|\\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\\+([0-9a-zA-Z-]+(?:\\.[0-9a-zA-Z-]+)*))?$");

    private AppBundle() {}

    record File(String path, byte[] bytes) {}

    record Bundle(List<File> files, byte[] signature, String hash,
                  long sizeBytes) {
        File file(String path) {
            for (File f : files) {
                if (f.path().equals(path)) {
                    return f;
                }
            }
            return null;
        }
    }

    /** The validated manifest. */
    record Manifest(
            String id,
            String name,
            String version,
            String description,
            String icon,
            String entry,
            long level,
            List<String> features,
            Map<String, Object> window,
            Map<String, Object> publisher,
            String updateUrl,
            Scopes scopes) {}

    static RpcException appError(String code, String message, Map<String, Object> extra) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", code);
        if (extra != null) {
            data.putAll(extra);
        }
        return new RpcException(RpcException.INVALID_PARAMS, message, data);
    }

    static RpcException invalidBundle(String detail, String path) {
        var extra = new LinkedHashMap<String, Object>();
        extra.put("detail", detail);
        extra.put("path", path);
        return appError("invalid-bundle", "invalid bundle: " + detail, extra);
    }

    static RpcException invalidManifest(String detail, String field) {
        var extra = new LinkedHashMap<String, Object>();
        extra.put("detail", detail);
        extra.put("field", field);
        return appError("invalid-manifest", "invalid manifest: " + detail, extra);
    }

    static boolean isBundlePath(String path) {
        if (path.isEmpty()
                || path.getBytes(StandardCharsets.UTF_8).length > MAX_PATH_BYTES
                || path.startsWith("/")
                || path.contains("\\")
                || path.contains("\0")) {
            return false;
        }
        for (String seg : path.split("/", -1)) {
            if (seg.isEmpty() || seg.equals(".") || seg.equals("..")) {
                return false;
            }
        }
        return true;
    }

    static int compareBytes(String a, String b) {
        return Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    static String hex(byte[] bytes) {
        var sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b & 0xff));
        }
        return sb.toString();
    }

    static byte[] sha256(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * {@code bundle_hash}: SHA-256 over path, NUL, length, NUL, bytes in byte
     * order.
     */
    static String bundleHash(List<File> files) {
        var sorted = new ArrayList<>(files);
        sorted.sort((x, y) -> compareBytes(x.path(), y.path()));
        try {
            var md = MessageDigest.getInstance("SHA-256");
            for (File f : sorted) {
                md.update(f.path().getBytes(StandardCharsets.UTF_8));
                md.update((byte) 0);
                md.update(Integer.toString(f.bytes().length).getBytes(StandardCharsets.UTF_8));
                md.update((byte) 0);
                md.update(f.bytes());
            }
            return "sha256:" + hex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static String hashHex(String hash) {
        return hash.startsWith("sha256:") ? hash.substring(7) : hash;
    }

    /**
     * {@code read_bundle_dir}: every regular file, no links or special files,
     * within the limits.
     */
    static Bundle read(Path root) {
        record Entry(String path, Path abs) {}
        var entries = new ArrayList<Entry>();
        long total = 0;
        var stack = new ArrayList<Map.Entry<Path, String>>();
        stack.add(Map.entry(root, ""));
        while (!stack.isEmpty()) {
            var top = stack.removeLast();
            List<Path> children;
            try (var list = Files.list(top.getKey())) {
                children = list.toList();
            } catch (IOException e) {
                throw invalidBundle("cannot read a directory: " + e.getMessage(), null);
            }
            for (Path child : children) {
                String name = child.getFileName().toString();
                String path = top.getValue().isEmpty() ? name : top.getValue() + "/" + name;
                if (!isBundlePath(path)) {
                    throw invalidBundle("a bundle path breaks the path rules", null);
                }
                if (Files.isSymbolicLink(child)) {
                    throw invalidBundle("symlinks are not allowed", path);
                }
                if (Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) {
                    stack.add(Map.entry(child, path));
                    continue;
                }
                if (!Files.isRegularFile(child, LinkOption.NOFOLLOW_LINKS)) {
                    throw invalidBundle("special files are not allowed", path);
                }
                long len;
                try {
                    len = Files.size(child);
                } catch (IOException e) {
                    throw invalidBundle("cannot stat a file: " + e.getMessage(), path);
                }
                if (path.equals(SIGNATURE_FILE) && len > MAX_SIGNATURE_BYTES) {
                    throw invalidBundle("intent-app.sig is larger than 16 KiB", SIGNATURE_FILE);
                }
                if (len > MAX_FILE_BYTES) {
                    throw invalidBundle("a file is larger than 16 MiB", path);
                }
                total += len;
                if (total > MAX_TOTAL_BYTES) {
                    throw invalidBundle("the bundle is larger than 64 MiB", null);
                }
                entries.add(new Entry(path, child));
                if (entries.size() > MAX_FILES) {
                    throw invalidBundle("the bundle has more than 2000 files", null);
                }
            }
        }
        entries.sort((a, b) -> compareBytes(a.path(), b.path()));
        var files = new ArrayList<File>();
        long size = 0;
        long read = 0;
        byte[] signature = null;
        for (Entry e : entries) {
            byte[] bytes;
            try {
                if (Files.isSymbolicLink(e.abs()) || !Files.isRegularFile(e.abs(), LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("not a regular file");
                }
                bytes = Files.readAllBytes(e.abs());
            } catch (IOException ex) {
                throw invalidBundle("cannot read a file: " + ex.getMessage(), e.path());
            }
            if (bytes.length > MAX_FILE_BYTES) {
                throw invalidBundle("a file is larger than 16 MiB", e.path());
            }
            read += bytes.length;
            if (read > MAX_TOTAL_BYTES) {
                throw invalidBundle("the bundle is larger than 64 MiB", null);
            }
            if (e.path().equals(SIGNATURE_FILE)) {
                if (bytes.length > MAX_SIGNATURE_BYTES) {
                    throw invalidBundle("intent-app.sig is larger than 16 KiB", SIGNATURE_FILE);
                }
                signature = bytes;
                continue;
            }
            size += bytes.length;
            files.add(new File(e.path(), bytes));
        }
        return new Bundle(files, signature, bundleHash(files), size);
    }

    static boolean isAppId(String id) {
        return ID.matcher(id).matches();
    }

    static boolean isControl(int c) {
        return c <= 0x1f || (c >= 0x7f && c <= 0x9f);
    }

    static boolean hasControl(String s) {
        return s.codePoints().anyMatch(AppBundle::isControl);
    }

    static boolean printableAscii(String s, int max) {
        return !s.isEmpty() && s.length() <= max && s.chars().allMatch(b -> b >= 0x21 && b <= 0x7e);
    }

    static boolean isHttpsUrl(String s) {
        if (!printableAscii(s, 2048)
                || !s.startsWith("https://")
                || s.contains("\\")
                || s.length() <= 8
                || s.charAt(8) == '/') {
            return false;
        }
        try {
            var u = URI.create(s);
            return "https".equals(u.getScheme()) && u.getHost() != null && !u.getHost().isEmpty();
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static String debug(String s) {
        return Toml.rustDebug(s);
    }

    /** {@code parse_signature}: the five-key signature document. */
    static Map<String, Object> parseSignature(byte[] bytes) {
        Function<String, RpcException> bad = d -> invalidBundle("intent-app.sig: " + d, SIGNATURE_FILE);
        Object value;
        try {
            value = Json.parse(new String(bytes, StandardCharsets.UTF_8));
        } catch (RuntimeException e) {
            throw bad.apply("not JSON");
        }
        if (!(value instanceof Map<?, ?> obj)) {
            throw bad.apply("not an object");
        }
        var keys = List.of("sigVersion", "algorithm", "keyId", "bundleHash", "signature");
        if (obj.size() != keys.size() || !keys.stream().allMatch(obj::containsKey)) {
            throw bad.apply("needs exactly sigVersion, algorithm, keyId, bundleHash, signature");
        }
        if (!(obj.get("sigVersion") instanceof Long v) || v != 1) {
            throw bad.apply("sigVersion must be 1");
        }
        for (String k : List.of("algorithm", "keyId", "bundleHash", "signature")) {
            if (!(obj.get(k) instanceof String)) {
                throw bad.apply(k + " must be a string");
            }
        }
        String algorithm = (String) obj.get("algorithm");
        if (algorithm.isEmpty() || algorithm.length() > 32 || !algorithm.chars().allMatch(b ->
                (b >= 'a' && b <= 'z')
                        || (b >= '0' && b <= '9')
                        || b == '-')) {
            throw bad.apply("algorithm breaks its rule");
        }
        String keyId = (String) obj.get("keyId");
        if (!printableAscii(keyId, 256)) {
            throw bad.apply("keyId breaks its rule");
        }
        String hash = (String) obj.get("bundleHash");
        if (!hash.startsWith("sha256:") || hash.length() != 71 || !hash.substring(7)
                .chars()
                .allMatch(b -> (b >= '0' && b <= '9')
                        || (b >= 'a' && b <= 'f'))) {
            throw bad.apply("bundleHash breaks its rule");
        }
        String sig = (String) obj.get("signature");
        if (sig.isEmpty() || sig.length() > 1024 || !sig.chars().allMatch(b ->
                b < 0x80
                        && (Character.isLetterOrDigit(b) || b == '_' || b == '-'))) {
            throw bad.apply("signature breaks its rule");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("sigVersion", 1L);
        out.put("algorithm", algorithm);
        out.put("keyId", keyId);
        out.put("bundleHash", hash);
        out.put("signature", sig);
        return out;
    }

    private static void checkKeys(Map<?, ?> obj, List<String> allowed,
            String at) {
        for (Object key : obj.keySet()) {
            if (!allowed.contains(key)) {
                throw invalidManifest("unknown key " + debug((String) key), at + "/" + ((String) key).replace("~", "~0").replace("/", "~1"));
            }
        }
    }

    private static Long optU32(Map<?, ?> obj, String key,
            String at, long lo, long hi) {
        if (!obj.containsKey(key)) {
            return null;
        }
        String field = at + "/" + key;
        if (!(obj.get(key) instanceof Long n) || n < 0 || n > 0xffffffffL) {
            throw invalidManifest(key + " must be an integer", field);
        }
        if (n < lo || n > hi) {
            throw invalidManifest(key + " must be " + lo + "–" + hi, field);
        }
        return n;
    }

    private static Boolean optBool(Map<?, ?> obj, String key,
            String at) {
        if (!obj.containsKey(key)) {
            return null;
        }
        if (obj.get(key) instanceof Boolean b) {
            return b;
        }
        throw invalidManifest(key + " must be a boolean", at + "/" + key);
    }

    private static String bundleFile(Map<?, ?> top, Bundle bundle,
            String key, String ext) {
        String field = "/" + key;
        if (!top.containsKey(key)) {
            return null;
        }
        if (!(top.get(key) instanceof String p)) {
            throw invalidManifest(key + " must be a string", field);
        }
        if (!isBundlePath(p) || !ModelNames.asciiLower(p).endsWith(ext)) {
            throw invalidManifest(key + " must be a bundle path of a " + ext + " file", field);
        }
        if (bundle.file(p) == null) {
            throw invalidManifest(key + " names no file of the bundle", field);
        }
        return p;
    }

    /** {@code parse_manifest} (non-privileged build). */
    static Manifest parseManifest(Bundle bundle) {
        File file = bundle.file(MANIFEST_FILE);
        if (file == null) {
            throw invalidManifest("intent-app.json is missing", "");
        }
        if (file.bytes().length > MAX_MANIFEST_BYTES) {
            throw invalidManifest("intent-app.json is larger than 64 KiB", "");
        }
        Object value;
        try {
            value = Json.parse(new String(file.bytes(), StandardCharsets.UTF_8));
        } catch (RuntimeException e) {
            throw invalidManifest("not JSON: " + e.getMessage(), "");
        }
        if (!(value instanceof Map<?, ?> top)) {
            throw invalidManifest("the manifest must be an object", "");
        }
        checkKeys(
                top,
                List.of("manifestVersion", "id", "name", "version", "description", "icon",
                        "entry", "permissions", "window", "publisher", "updateUrl"),
                "");
        if (!(top.get("manifestVersion") instanceof Long mv) || mv != 1) {
            throw invalidManifest("manifestVersion must be 1", "/manifestVersion");
        }
        if (!(top.get("id") instanceof String id) || !isAppId(id)) {
            throw invalidManifest("id breaks the id rule", "/id");
        }
        if (!(top.get("name") instanceof String rawName)) {
            throw invalidManifest("name must be a string", "/name");
        }
        String name = SkillService.rustTrim(rawName);
        int n = name.codePointCount(0, name.length());
        if (n == 0 || n > 64 || hasControl(name)) {
            throw invalidManifest("name must be 1–64 chars without control chars", "/name");
        }
        if (!(top.get("version") instanceof String version) || version.length() > 64 || !SEMVER.matcher(version).matches()) {
            throw invalidManifest("version must be SemVer 2.0.0, at most 64 chars", "/version");
        }
        String description = null;
        if (top.containsKey("description")) {
            if (!(top.get("description") instanceof String d) || d.codePointCount(0, d.length()) > 280) {
                throw invalidManifest("description must be a string of at most 280 chars", "/description");
            }
            description = d;
        }
        String icon = bundleFile(top, bundle, "icon", ".png");
        String entry = bundleFile(top, bundle, "entry", ".html");
        if (entry == null) {
            if (bundle.file("index.html") == null) {
                throw invalidManifest("the default entry index.html is missing", "/entry");
            }
            entry = "index.html";
        }
        if (!(top.get("permissions") instanceof Map<?, ?> perms)) {
            throw invalidManifest("permissions must be an object", "/permissions");
        }
        checkKeys(perms, List.of("level", "features", "scopes"), "/permissions");
        if (!(perms.get("level") instanceof Long level) || level < 1 || level > 3) {
            throw invalidManifest("level must be 1, 2 or 3", "/permissions/level");
        }
        var features = new ArrayList<String>();
        if (perms.containsKey("features")) {
            if (!(perms.get("features") instanceof List<?> items)) {
                throw invalidManifest("features must be an array", "/permissions/features");
            }
            for (int i = 0; i < items.size(); i++) {
                String field = "/permissions/features/" + i;
                if (!(items.get(i) instanceof String f)) {
                    throw invalidManifest("a feature must be a string", field);
                }
                if (!APPS_PRIVILEGED && M3_FEATURES.contains(f)) {
                    throw invalidManifest("feature " + debug(f) + " is not available on this daemon", field);
                }
                if (RESERVED_FEATURES.contains(f)) {
                    throw invalidManifest("feature " + debug(f) + " is reserved", field);
                }
                if (!FEATURES.contains(f)) {
                    throw invalidManifest("unknown feature " + debug(f), field);
                }
                if (level < 3 && LEVEL3_FEATURES.contains(f)) {
                    throw invalidManifest("feature " + debug(f) + " needs level 3", field);
                }
                if (features.contains(f)) {
                    throw invalidManifest("duplicate feature " + debug(f), field);
                }
                if (level == 1) {
                    throw invalidManifest("a level 1 app has no features", field);
                }
                features.add(f);
            }
        }
        features.sort(AppBundle::compareBytes);
        if (!APPS_PRIVILEGED && perms.containsKey("scopes")) {
            throw invalidManifest("scopes are not available on this daemon", "/permissions/scopes");
        }
        Scopes scopes = AppScopes.parseManifest(perms, level, features);
        var window = new LinkedHashMap<String, Object>();
        if (!top.containsKey("window")) {
            window.put("width", 960L);
            window.put("height", 640L);
            window.put("minWidth", null);
            window.put("minHeight", null);
            window.put("resizable", true);
            window.put("alwaysOnTop", false);
        } else {
            if (!(top.get("window") instanceof Map<?, ?> w)) {
                throw invalidManifest("window must be an object", "/window");
            }
            checkKeys(w, List.of("width", "height", "minWidth", "minHeight", "resizable", "alwaysOnTop"), "/window");
            Long width = optU32(w, "width", "/window", 320, 4096);
            long wv = width == null ? 960 : width;
            Long height = optU32(w, "height", "/window", 240, 4096);
            long hv = height == null ? 640 : height;
            Long minWidth = optU32(w, "minWidth", "/window", 320, wv);
            Long minHeight = optU32(w, "minHeight", "/window", 240, hv);
            Boolean resizable = optBool(w, "resizable", "/window");
            Boolean onTop = optBool(w, "alwaysOnTop", "/window");
            if (Boolean.TRUE.equals(onTop) && !features.contains("alwaysOnTop")) {
                throw invalidManifest("alwaysOnTop needs the alwaysOnTop feature", "/window/alwaysOnTop");
            }
            window.put("width", wv);
            window.put("height", hv);
            window.put("minWidth", minWidth);
            window.put("minHeight", minHeight);
            window.put("resizable", resizable == null || resizable);
            window.put("alwaysOnTop", Boolean.TRUE.equals(onTop));
        }
        Map<String, Object> publisher = null;
        if (top.containsKey("publisher")) {
            if (!(top.get("publisher") instanceof Map<?, ?> p)) {
                throw invalidManifest("publisher must be an object", "/publisher");
            }
            checkKeys(p, List.of("name", "url", "keyId"), "/publisher");
            if (!(p.get("name") instanceof String pn)) {
                throw invalidManifest("publisher name is required", "/publisher/name");
            }
            String pname = SkillService.rustTrim(pn);
            int len = pname.codePointCount(0, pname.length());
            if (len == 0 || len > 128 || hasControl(pname)) {
                throw invalidManifest("publisher name must be 1–128 chars without control chars", "/publisher/name");
            }
            String url = null;
            if (p.containsKey("url")) {
                if (!(p.get("url") instanceof String u) || !isHttpsUrl(u)) {
                    throw invalidManifest("publisher url must be an absolute https URL", "/publisher/url");
                }
                url = u;
            }
            String keyId = null;
            if (p.containsKey("keyId")) {
                if (!(p.get("keyId") instanceof String k) || !printableAscii(k, 256)) {
                    throw invalidManifest("publisher keyId must be 1–256 printable ASCII chars", "/publisher/keyId");
                }
                keyId = k;
            }
            publisher = new LinkedHashMap<>();
            publisher.put("name", pname);
            publisher.put("url", url);
            publisher.put("keyId", keyId);
        }
        String updateUrl = null;
        if (top.containsKey("updateUrl")) {
            if (!(top.get("updateUrl") instanceof String u) || !isHttpsUrl(u)) {
                throw invalidManifest("updateUrl must be an absolute https URL", "/updateUrl");
            }
            updateUrl = u;
        }
        return new Manifest(
                id,
                name,
                version,
                description,
                icon,
                entry,
                level,
                features,
                window,
                publisher,
                updateUrl,
                scopes);
    }

    static final Map<String, String> MIME = new HashMap<>(
            Map.ofEntries(
                    Map.entry("html", "text/html"),
                    Map.entry("js", "text/javascript"),
                    Map.entry("mjs", "text/javascript"),
                    Map.entry("css", "text/css"),
                    Map.entry("json", "application/json"),
                    Map.entry("map", "application/json"),
                    Map.entry("svg", "image/svg+xml"),
                    Map.entry("png", "image/png"),
                    Map.entry("jpg", "image/jpeg"),
                    Map.entry("jpeg", "image/jpeg"),
                    Map.entry("gif", "image/gif"),
                    Map.entry("webp", "image/webp"),
                    Map.entry("ico", "image/x-icon"),
                    Map.entry("woff", "font/woff"),
                    Map.entry("woff2", "font/woff2"),
                    Map.entry("ttf", "font/ttf"),
                    Map.entry("otf", "font/otf"),
                    Map.entry("wasm", "application/wasm"),
                    Map.entry("txt", "text/plain"),
                    Map.entry("mp3", "audio/mpeg"),
                    Map.entry("mp4", "video/mp4"),
                    Map.entry("webm", "video/webm")));

    static String mimeType(String path) {
        int dot = path.lastIndexOf('.');
        String ext = dot < 0 ? "" : ModelNames.asciiLower(path.substring(dot + 1));
        return MIME.getOrDefault(ext, "application/octet-stream");
    }

    /** {@code write_bundle}: stage the files, then rename the folder into place. */
    static void write(Bundle bundle, Path dir) throws IOException {
        Path parent = dir.getParent();
        Files.createDirectories(parent);
        Path staging = parent.resolve(".staging-" + UUID.randomUUID()
                .toString()
                .replace("-", ""));
        try {
            for (File f : bundle.files()) {
                Path target = staging.resolve(f.path());
                Files.createDirectories(target.getParent());
                Files.write(target, f.bytes());
            }
            Files.createDirectories(staging);
            Files.move(staging, dir, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            deleteTree(staging);
            throw e;
        }
    }

    static void deleteTree(Path p) {
        if (!Files.exists(p, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var walk = Files.walk(p)) {
            walk.sorted(Comparator.reverseOrder()).forEach(x -> {
                try {
                    Files.deleteIfExists(x);
                } catch (IOException e) {
                    // best effort
                }
            });
        } catch (IOException e) {
            // best effort
        }
    }

    /**
     * {@code read_installed}: one bundle file, no links, inside the bundle
     * folder.
     */
    static byte[] readInstalled(Path dir, String path) {
        if (!isBundlePath(path) || path.equals(SIGNATURE_FILE)) {
            return null;
        }
        Path target = dir;
        for (String seg : path.split("/")) {
            target = target.resolve(seg);
            if (Files.isSymbolicLink(target) || !Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                return null;
            }
        }
        try {
            Path root = dir.toRealPath();
            Path resolved = target.toRealPath();
            if (!resolved.startsWith(root) || !Files.isRegularFile(resolved, LinkOption.NOFOLLOW_LINKS)) {
                return null;
            }
            byte[] bytes = Files.readAllBytes(resolved);
            return bytes.length > MAX_FILE_BYTES ? null : bytes;
        } catch (IOException e) {
            return null;
        }
    }
}
