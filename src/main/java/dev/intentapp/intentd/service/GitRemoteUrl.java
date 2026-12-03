package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.List;

/**
 * A git remote URL reduced to host and path (intentd's {@code
 * intent_core::git_remote_url}): scheme URLs ({@code https}, {@code http},
 * {@code ssh}, {@code git}, {@code file}) and scp-like {@code
 * [user@]host:path}; local paths and unknown schemes do not parse.
 */
record GitRemoteUrl(String host, String path) {
    /** An owner / name pair. */
    record RepoRef(String owner, String name) {}

    private static final List<String> KNOWN_SCHEMES = List.of("https", "http", "ssh", "git");

    private static boolean asciiEqualsIgnoreCase(String a, String b) {
        if (a.length() != b.length()) {
            return false;
        }
        for (int i = 0; i < a.length(); i++) {
            char x = a.charAt(i);
            char y = b.charAt(i);
            if (x != y && !(x < 128 && y < 128 && Character.toLowerCase(x) == Character.toLowerCase(y))) {
                return false;
            }
        }
        return true;
    }

    private static String trimEndSlashes(String s) {
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == '/') {
            end--;
        }
        return s.substring(0, end);
    }

    private static int indexOfAny(String s, String chars) {
        for (int i = 0; i < s.length(); i++) {
            if (chars.indexOf(s.charAt(i)) >= 0) {
                return i;
            }
        }
        return -1;
    }

    /** {@code strip_userinfo}: the part after the last {@code @}; null when empty. */
    private static String stripUserinfo(String authority) {
        int at = authority.lastIndexOf('@');
        String hostPort = at < 0 ? authority : authority.substring(at + 1);
        return hostPort.isEmpty() ? null : hostPort;
    }

    private static String stripNumericPort(String hostPort) {
        int colon = hostPort.lastIndexOf(':');
        if (colon >= 0) {
            String port = hostPort.substring(colon + 1);
            if (!port.isEmpty() && port.chars().allMatch(ch -> ch >= '0' && ch <= '9')) {
                return hostPort.substring(0, colon);
            }
        }
        return hostPort;
    }

    static GitRemoteUrl parse(String url) {
        String trimmed = SetContentRules.trimUnicode(url);
        String authority;
        String path;
        int sep = trimmed.indexOf("://");
        if (sep >= 0) {
            String scheme = trimmed.substring(0, sep);
            String rest = trimmed.substring(sep + 3);
            if (asciiEqualsIgnoreCase(scheme, "file")) {
                int slash = rest.indexOf('/');
                if (slash < 0) {
                    return null;
                }
                String host = rest.substring(0, slash);
                if (!(host.isEmpty() || asciiEqualsIgnoreCase(host, "localhost"))) {
                    return null;
                }
                String p = trimEndSlashes(rest.substring(slash));
                return p.isEmpty() ? null : new GitRemoteUrl(host, p);
            }
            if (KNOWN_SCHEMES.stream().noneMatch(s -> asciiEqualsIgnoreCase(scheme, s))) {
                return null;
            }
            int end = indexOfAny(rest, "/?#");
            if (end < 0) {
                return null;
            }
            path = rest.substring(end);
            if (!path.startsWith("/")) {
                return null;
            }
            int q = indexOfAny(path, "?#");
            if (q >= 0) {
                path = path.substring(0, q);
            }
            String hostPort = stripUserinfo(rest.substring(0, end));
            if (hostPort == null) {
                return null;
            }
            authority = stripNumericPort(hostPort);
        } else {
            int colon = trimmed.indexOf(':');
            if (colon < 0) {
                return null;
            }
            String auth = trimmed.substring(0, colon);
            path = trimmed.substring(colon + 1);
            boolean dosDrive = auth.length() == 1
                    && ((auth.charAt(0) >= 'a' && auth.charAt(0) <= 'z')
                            || (auth.charAt(0) >= 'A' && auth.charAt(0) <= 'Z'))
                    && (path.startsWith("/") || path.startsWith("\\"));
            if (auth.contains("/") || auth.contains("\\") || dosDrive) {
                return null;
            }
            authority = stripUserinfo(auth);
            if (authority == null) {
                return null;
            }
        }
        path = trimEndSlashes(path);
        if (authority.isEmpty() || path.isEmpty()) {
            return null;
        }
        return new GitRemoteUrl(authority, path);
    }

    private List<String> segments() {
        var out = new ArrayList<String>();
        for (String s : path.split("/", -1)) {
            if (!s.isEmpty()) {
                out.add(s);
            }
        }
        return out;
    }

    private static String stripGitSuffix(String name) {
        if (name.length() >= 4 && asciiEqualsIgnoreCase(name.substring(name.length() - 4), ".git")) {
            return name.substring(0, name.length() - 4);
        }
        return name;
    }

    private static RepoRef fromSegments(String owner, String name) {
        String n = stripGitSuffix(name);
        if (stripGitSuffix(owner).isEmpty() || n.isEmpty()) {
            return null;
        }
        return new RepoRef(owner, n);
    }

    /** {@code github_repo}: exactly {@code owner/name} on github.com. */
    RepoRef githubRepo() {
        if (!asciiEqualsIgnoreCase(host, "github.com") && !asciiEqualsIgnoreCase(host, "www.github.com")) {
            return null;
        }
        List<String> seg = segments();
        return seg.size() == 2 ? fromSegments(seg.get(0), seg.get(1)) : null;
    }

    /** {@code repo_slug}: the last two segments, any host. */
    RepoRef repoSlug() {
        List<String> seg = segments();
        return seg.size() < 2 ? null : fromSegments(seg.get(seg.size() - 2), seg.get(seg.size() - 1));
    }

    static RepoRef github(String url) {
        GitRemoteUrl u = parse(url);
        return u == null ? null : u.githubRepo();
    }
}
