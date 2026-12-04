package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * Path rules of the privileged app capabilities ({@code app_ops/paths.rs}):
 * the daemon's blocked paths, the sensitive home folders, canonical grant
 * roots and the access check of a resolved path against the granted roots.
 * Unix only: the Windows name rules and case folding are not ported.
 */
final class AppPaths {
    static final int MAX_PATH_BYTES = 4096;

    static final List<String> SENSITIVE = List.of(".ssh", ".aws", ".gnupg", ".kube", ".azure", ".docker",
            ".config/gcloud", ".netrc", ".git-credentials", ".npmrc", ".pypirc");

    private AppPaths() {}

    enum Access {
        READ,
        WRITE
    }

    record Root(Path path, Access access) {}

    static Path canonicalize(Path p) throws IOException {
        return p.toRealPath();
    }

    /** {@code within}: component-wise prefix. */
    static boolean within(Path p, Path base) {
        return p.startsWith(base);
    }

    static String shown(Path p) {
        return p.toString();
    }

    static RpcException outsideRoot(String reason, Path path) {
        String s = shown(path);
        var extra = new LinkedHashMap<String, Object>();
        extra.put("reason", reason);
        extra.put("path", s);
        return AppBundle.appError("path-outside-root", "path outside the granted roots (" + reason + "): " + s, extra);
    }

    static RpcException invalidParams(String detail) {
        return AppLibrary.invalidParams(detail);
    }

    /** The original and the canonical form (or the canonical parent joined). */
    private static List<Path> bothForms(Path p) {
        var out = new ArrayList<Path>();
        out.add(p);
        try {
            Path c = canonicalize(p);
            if (!c.equals(p)) {
                out.add(c);
            }
        } catch (IOException e) {
            Path parent = p.getParent();
            Path name = p.getFileName();
            if (parent != null && name != null) {
                try {
                    Path joined = canonicalize(parent).resolve(name);
                    if (!joined.equals(p)) {
                        out.add(joined);
                    }
                } catch (IOException ignored) {
                    // Neither form exists.
                }
            }
        }
        return out;
    }

    /** {@code PathPolicy}. */
    static final class Policy {
        private final List<Path> blocked;
        private final List<Path> sensitive;
        private final Path home;

        Policy(List<Path> blockedRaw, Path home) {
            var b = new ArrayList<Path>();
            for (Path p : blockedRaw) {
                if (p.isAbsolute()) {
                    b.addAll(bothForms(p));
                }
            }
            var s = new ArrayList<Path>();
            if (home != null) {
                for (String rel : SENSITIVE) {
                    s.addAll(bothForms(home.resolve(rel)));
                }
                if (System.getProperty("os.name", "")
                        .toLowerCase()
                        .contains("mac")) {
                    s.addAll(bothForms(home.resolve("Library/Keychains")));
                }
            }
            this.blocked = List.copyOf(b);
            this.sensitive = List.copyOf(s);
            this.home = home;
        }

        private Policy(List<Path> blocked, List<Path> sensitive, Path home) {
            this.blocked = blocked;
            this.sensitive = sensitive;
            this.home = home;
        }

        /** {@code PathPolicy::for_daemon}. */
        static Policy forDaemon(Path dataDir) {
            var blocked = new ArrayList<Path>();
            if (dataDir != null) {
                blocked.add(dataDir);
                String cfg = System.getenv("INTENTD_CONFIG");
                blocked.add(cfg != null && !cfg.isEmpty()
                        ? Path.of(cfg)
                        : dataDir.resolve("config.toml"));
            }
            Path home = homeDir();
            blocked.addAll(projectDirs(home));
            for (var e : System.getenv().entrySet()) {
                String key = e.getKey();
                boolean namesPath = List.of("_DIR", "_PATH", "_CONFIG", "_FILE", "_SOCKET")
                        .stream()
                        .anyMatch(key::endsWith);
                if (key.startsWith("INTENTD_") && namesPath && !e.getValue().isEmpty()) {
                    try {
                        Path p = Path.of(e.getValue());
                        if (p.isAbsolute()) {
                            blocked.add(p);
                        }
                    } catch (InvalidPathException ignored) {
                        // Not a path.
                    }
                }
            }
            if (home != null) {
                blocked.add(home.resolve("intent/.secrets.json"));
                blocked.add(home.resolve("intent/secrets.json"));
            }
            return new Policy(blocked, home);
        }

        Policy withBlocked(List<Path> extra) {
            var b = new ArrayList<>(blocked);
            for (Path p : extra) {
                if (p.isAbsolute()) {
                    b.addAll(bothForms(p));
                }
            }
            return new Policy(List.copyOf(b), sensitive, home);
        }

        Path home() {
            return home;
        }

        boolean isBlocked(Path p) {
            return blocked.stream().anyMatch(b -> within(p, b));
        }

        boolean touchesBlocked(Path p) {
            return blocked.stream().anyMatch(b -> within(p, b) || within(b, p));
        }

        boolean isSensitive(Path p) {
            return sensitive.stream().anyMatch(s -> within(p, s));
        }

        boolean cutsSensitive(Path root, Path p) {
            return sensitive.stream().anyMatch(s -> within(s, p) && !within(root, s));
        }

        boolean rootReaches(Path root, Path p) {
            return within(p, root) && !isBlocked(p) && sensitive.stream().allMatch(s -> !within(p, s) || within(root, s));
        }

        /** {@code expand}: {@code ~/} against the home folder. */
        Path expand(String entry) {
            if (entry.startsWith("~/")) {
                return home == null ? null : home.resolve(entry.substring(2));
            }
            return Path.of(entry);
        }

        /** {@code canonical_root}. */
        Path canonicalRoot(Path raw, boolean dirOnly) {
            checkRaw(raw);
            Path canon;
            try {
                canon = canonicalize(raw);
            } catch (IOException e) {
                throw outsideRoot("outside-root", raw);
            }
            if (dirOnly && !Files.isDirectory(canon)) {
                throw outsideRoot("outside-root", canon);
            }
            if (isBlocked(canon)) {
                throw outsideRoot("blocked", canon);
            }
            return canon;
        }
    }

    static Path homeDir() {
        String h = System.getenv("HOME");
        if (h == null || h.isEmpty()) {
            h = System.getProperty("user.home");
        }
        return h == null || h.isEmpty()
                ? null
                : Path.of(h);
    }

    /** The {@code directories::ProjectDirs("", "", "intentd")} folders. */
    static List<Path> projectDirs(Path home) {
        var out = new ArrayList<Path>();
        if (home == null) {
            return out;
        }
        if (System.getProperty("os.name", "")
                .toLowerCase()
                .contains("mac")) {
            Path base = home.resolve("Library");
            out.add(base.resolve("Application Support/intentd"));
            out.add(base.resolve("Application Support/intentd"));
            out.add(base.resolve("Application Support/intentd"));
            out.add(base.resolve("Caches/intentd"));
            return out;
        }
        Path data = xdg("XDG_DATA_HOME", home.resolve(".local/share"));
        out.add(data.resolve("intentd"));
        out.add(data.resolve("intentd"));
        out.add(xdg("XDG_CONFIG_HOME", home.resolve(".config")).resolve("intentd"));
        out.add(xdg("XDG_CACHE_HOME", home.resolve(".cache")).resolve("intentd"));
        out.add(xdg("XDG_STATE_HOME", home.resolve(".local/state")).resolve("intentd"));
        String runtime = System.getenv("XDG_RUNTIME_DIR");
        if (runtime != null && Path.of(runtime).isAbsolute()) {
            out.add(Path.of(runtime).resolve("intentd"));
        }
        return out;
    }

    private static Path xdg(String var, Path fallback) {
        String v = System.getenv(var);
        return v != null && !v.isEmpty() && Path.of(v).isAbsolute()
                ? Path.of(v)
                : fallback;
    }

    static void checkRaw(Path p) {
        String s = p.toString();
        if (!p.isAbsolute() || s.getBytes(StandardCharsets.UTF_8).length > MAX_PATH_BYTES || s.contains("\0")) {
            throw invalidParams("path must be an absolute path of at most 4096 bytes without NUL");
        }
    }

    static boolean hasDotSegment(String raw) {
        for (String s : raw.split("[/\\\\]", -1)) {
            if (s.equals(".") || s.equals("..")) {
                return true;
            }
        }
        return false;
    }

    /**
     * {@code resolve}: the canonical form of an absolute path; a missing tail
     * is joined to the canonical form of its deepest existing ancestor.
     */
    static Path resolve(String raw) {
        if (raw.contains("\0")) {
            throw invalidParams("path must be an absolute path of at most 4096 bytes without NUL");
        }
        Path p;
        try {
            p = Path.of(raw);
        } catch (InvalidPathException e) {
            throw invalidParams("path must be an absolute path of at most 4096 bytes without NUL");
        }
        checkRaw(p);
        if (hasDotSegment(raw)) {
            throw invalidParams("path segments must not be . or ..");
        }
        try {
            return canonicalize(p);
        } catch (IOException ignored) {
            // Walk up to an existing ancestor.
        }
        var rest = new ArrayList<Path>();
        Path cur = p;
        while (true) {
            Path name = cur.getFileName();
            if (name == null) {
                throw invalidParams("path segments must not be . or ..");
            }
            rest.add(name);
            cur = cur.getParent();
            if (cur == null) {
                throw outsideRoot("outside-root", p);
            }
            try {
                Path out = canonicalize(cur);
                for (int i = rest.size() - 1; i >= 0; i--) {
                    out = out.resolve(rest.get(i));
                }
                return out;
            } catch (IOException ignored) {
                // Keep walking up.
            }
        }
    }

    /**
     * {@code check_access}: the first granted root of {@code access} that
     * reaches {@code p}.
     */
    static Root checkAccess(Policy policy, List<Root> roots, Path p,
                            Access access) {
        if (policy.isBlocked(p)) {
            throw outsideRoot("blocked", p);
        }
        for (Root root : roots) {
            if (root.access() == access && within(p, root.path()) && policy.rootReaches(root.path(), p)) {
                return root;
            }
        }
        boolean inRoot = roots.stream().anyMatch(r -> within(p, r.path()));
        throw outsideRoot(inRoot && policy.isSensitive(p) ? "blocked" : "outside-root", p);
    }
}
