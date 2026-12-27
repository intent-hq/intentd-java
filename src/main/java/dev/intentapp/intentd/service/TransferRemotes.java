package dev.intentapp.intentd.service;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * Root-repository remote state for workspace transfer ({@code
 * transfer_remotes.rs}, intent-hq/intent#4438): a narrow, validated
 * allowlist of remote names, ordered fetch / push URLs (credentials
 * stripped) and refspecs, direct {@code refs/remotes/<name>/*} tips and the
 * workspace branch's upstream / push selection. The same validation runs on
 * export and import; anything a compliant export would not write fails
 * with a value-free error. Read through the git CLI.
 */
final class TransferRemotes {
    private TransferRemotes() {}

    static RpcException unsupportedConfig() {
        return RpcException.internal("remote transfer cannot safely preserve configured Git behavior; review remote URLs, refspecs and push selection on the source");
    }

    enum Skip {
        UNPORTABLE,
        AMBIGUOUS,
        NAME
    }

    static final class SkipException extends Exception {
        final Skip skip;

        SkipException(Skip skip) {
            super(skip.name(), null, false, false);
            this.skip = skip;
        }
    }

    static boolean hasLockSuffix(String s) {
        return s.length() >= 5 && s.substring(s.length() - 5).equalsIgnoreCase(".lock");
    }

    static boolean validRemoteName(String name) {
        return !name.isEmpty()
                && !name.startsWith("-")
                && !name.startsWith(".")
                && !name.contains("..")
                && !hasLockSuffix(name)
                && name.chars().allMatch(b ->
                        b < 0x80
                                && (Character.isLetterOrDigit(b)
                                        || b == '.'
                                        || b == '_'
                                        || b == '-'));
    }

    static boolean safeUser(String user) {
        return !user.isEmpty() && !user.startsWith("-") && user.chars().allMatch(b -> b < 0x80 && (Character.isLetterOrDigit(b) || "_-.+~".indexOf(b) >= 0));
    }

    static boolean safeHostPort(String host) {
        String h;
        String port;
        if (host.startsWith("[")) {
            int close = host.indexOf(']');
            if (close < 0) {
                return false;
            }
            String address = host.substring(1, close);
            if (AppScopes.parseIpv6(address) == null) {
                return false;
            }
            String tail = host.substring(close + 1);
            if (tail.isEmpty()) {
                port = null;
            } else if (tail.startsWith(":")) {
                port = tail.substring(1);
            } else {
                return false;
            }
            h = address;
        } else {
            int colon = host.indexOf(':');
            h = colon >= 0 ? host.substring(0, colon) : host;
            port = colon >= 0 ? host.substring(colon + 1) : null;
            if (h.isEmpty() || h.startsWith("-") || !h.chars().allMatch(b ->
                    b < 0x80
                            && (Character.isLetterOrDigit(b)
                                    || b == '.'
                                    || b == '-'
                                    || b == '_'))) {
                return false;
            }
        }
        if (h.isEmpty()) {
            return false;
        }
        if (port == null) {
            return true;
        }
        if (port.isEmpty() || !port.chars().allMatch(Character::isDigit) || port.length() > 5) {
            return false;
        }
        return Integer.parseInt(port) <= 65535;
    }

    /** {@code sanitize_remote_url}. */
    static String sanitizeRemoteUrl(String url) throws SkipException {
        if (url.contains("?") || url.contains("#")) {
            throw new SkipException(Skip.AMBIGUOUS);
        }
        if (url.isEmpty() || url.startsWith("-") || url.codePoints().anyMatch(c -> Character.isISOControl(c) || Character.isWhitespace(c) || c == '\\')) {
            throw new SkipException(Skip.UNPORTABLE);
        }
        int schemeEnd = 0;
        while (schemeEnd < url.length()) {
            char c = url.charAt(schemeEnd);
            if (!(c < 0x80
                    && (Character.isLetterOrDigit(c)
                            || c == '+'
                            || c == '.'
                            || c == '-'))) {
                break;
            }
            schemeEnd++;
        }
        String after = url.substring(schemeEnd);
        if (after.startsWith("::")) {
            throw new SkipException(Skip.UNPORTABLE);
        }
        if (after.startsWith("://")) {
            String scheme = url.substring(0, schemeEnd).toLowerCase(Locale.ROOT);
            String rest = after.substring(3);
            if (!List.of("https", "http", "ssh", "git").contains(scheme)) {
                throw new SkipException(Skip.UNPORTABLE);
            }
            try {
                var u = new URI(url);
                if (u.getHost() == null && u.getRawAuthority() == null || u.isOpaque()) {
                    throw new SkipException(Skip.UNPORTABLE);
                }
            } catch (URISyntaxException e) {
                throw new SkipException(Skip.UNPORTABLE);
            }
            int slash = rest.indexOf('/');
            String authority = slash >= 0 ? rest.substring(0, slash) : rest;
            String path = slash >= 0 ? rest.substring(slash) : "";
            int at = authority.lastIndexOf('@');
            String userinfo = at >= 0 ? authority.substring(0, at) : null;
            String host = at >= 0 ? authority.substring(at + 1) : authority;
            long ats = authority.chars()
                                .filter(c -> c == '@')
                                .count();
            if (authority.contains("%")
                    || ats > 1
                    || !safeHostPort(host)
                    || (userinfo != null && !safeUser(userinfo.split(":", -1)[0]))) {
                throw new SkipException(Skip.UNPORTABLE);
            }
            if (scheme.equals("https") || scheme.equals("http")) {
                return scheme + "://" + host + path;
            }
            if (userinfo == null) {
                return scheme + "://" + host + path;
            }
            int colon = userinfo.indexOf(':');
            String user = colon >= 0 ? userinfo.substring(0, colon) : userinfo;
            if (user.isEmpty()) {
                throw new SkipException(Skip.UNPORTABLE);
            }
            return scheme + "://" + user + "@" + host + path;
        }
        int colon = url.indexOf(':');
        if (colon < 0) {
            throw new SkipException(Skip.UNPORTABLE);
        }
        String prefix = url.substring(0, colon);
        String path = url.substring(colon + 1);
        int at = prefix.lastIndexOf('@');
        String user = at >= 0 ? prefix.substring(0, at) : null;
        String host = at >= 0 ? prefix.substring(at + 1) : prefix;
        if (prefix.contains("/")
                || prefix.length() < 2
                || !safeHostPort(host)
                || prefix.contains("%")
                || (user != null && !safeUser(user))
                || prefix.startsWith("@")
                || path.isEmpty()) {
            throw new SkipException(Skip.UNPORTABLE);
        }
        return url;
    }

    /** {@code validate_ref_under} (#4759 {@code RefName::parse_under}). */
    static boolean validRefUnder(String name, String prefix) {
        if (!prefix.endsWith("/") || !name.startsWith(prefix)) {
            return false;
        }
        String rest = name.substring(prefix.length());
        if (rest.isEmpty()
                || rest.startsWith("-")
                || rest.startsWith("/")
                || rest.contains("..")
                || rest.contains("@{")
                || rest.endsWith(".")
                || rest.codePoints().anyMatch(c -> Character.isISOControl(c) || Character.isWhitespace(c) || "~^:?*[\\".indexOf(c) >= 0)) {
            return false;
        }
        if (name.startsWith("refs/remotes/")) {
            String remoteRest = name.substring("refs/remotes/".length());
            int slash = remoteRest.indexOf('/');
            String remote = slash >= 0 ? remoteRest.substring(0, slash) : remoteRest;
            String branch = slash >= 0 ? remoteRest.substring(slash + 1) : "";
            if (remote.startsWith("-") || branch.startsWith("-")) {
                return false;
            }
        }
        for (String component : rest.split("/", -1)) {
            if (component.isEmpty()
                    || component.startsWith(".")
                    || component.endsWith(".")
                    || hasLockSuffix(component)
                    || component.equals("@")) {
                return false;
            }
        }
        return true;
    }

    static boolean isFullSha(String s) {
        return (s.length() == 40 || s.length() == 64) && s.chars().allMatch(c -> Character.digit(c, 16) >= 0 && c < 0x80);
    }

    /** {@code config_values}: every value of {@code key}, in order. */
    static List<String> configValues(Path repo, String key) {
        Result r = GitCli.run(repo, "config", "-z", "--get-all", key);
        var out = new ArrayList<String>();
        if (r.exit() == 1) {
            return out;
        }
        if (!r.ok()) {
            throw unsupportedConfig();
        }
        for (String v : r.out().split("\0", -1)) {
            out.add(v);
        }
        if (!out.isEmpty() && out.getLast().isEmpty() && r.out().endsWith("\0")) {
            out.removeLast();
        }
        return out;
    }

    static String configLast(Path repo, String key) {
        var v = configValues(repo, key);
        return v.isEmpty() ? null : v.getLast();
    }

    static void rejectUrlRewrites(Path repo, List<String> urls) {
        Result r = GitCli.run(repo, "config", "-z", "--get-regexp", "^url\\..*\\.(insteadof|pushinsteadof)$");
        if (r.exit() == 1) {
            return;
        }
        if (!r.ok()) {
            throw unsupportedConfig();
        }
        for (String entry : r.out().split("\0")) {
            int nl = entry.indexOf('\n');
            if (nl < 0) {
                continue;
            }
            String prefix = entry.substring(nl + 1);
            if (urls.stream().anyMatch(u -> u.startsWith(prefix))) {
                throw unsupportedConfig();
            }
        }
    }

    static void validateRefspec(String spec, String remote, boolean push) {
        BiPredicate<String, String> validPattern = (name, prefix) ->
                name.chars()
                    .filter(c -> c == '*')
                    .count()
                        <= 1
                        && validRefUnder(name.replace("*", "wildcard"), prefix);
        Predicate<String> remoteSource = n -> validPattern.test(n, "refs/heads/") || validPattern.test(n, "refs/tags/");
        if (!push && spec.startsWith("^")) {
            if (remoteSource.test(spec.substring(1))) {
                return;
            }
            throw unsupportedConfig();
        }
        String s = spec.startsWith("+") ? spec.substring(1) : spec;
        if (push && s.equals(":")) {
            return;
        }
        int colon = s.indexOf(':');
        if (colon < 0) {
            throw unsupportedConfig();
        }
        String source = s.substring(0, colon);
        String destination = s.substring(colon + 1);
        boolean validSource = remoteSource.test(source)
                || (push && (source.equals("HEAD") || source.isEmpty()));
        boolean validDestination = push ? remoteSource.test(destination) : validPattern.test(destination, "refs/remotes/" + remote + "/");
        if (validSource && validDestination && source.chars()
                .filter(c -> c == '*')
                .count()
                == destination.chars()
                              .filter(c -> c == '*')
                              .count()) {
            return;
        }
        throw unsupportedConfig();
    }

    static void validatePushDefault(String value) {
        if (!List.of("nothing", "current", "upstream", "tracking", "simple", "matching").contains(value)) {
            throw unsupportedConfig();
        }
    }

    /** The captured remote state of {@code git/refs.json}. */
    record Captured(List<Map<String, Object>> remotes, Map<String, Object> upstream, String pushRemote,
                    String remotePushDefault, String pushDefault) {}

    static List<String> remoteNames(Path repo) {
        Result r = GitCli.run(repo, "remote");
        if (!r.ok()) {
            throw unsupportedConfig();
        }
        var out = new ArrayList<String>();
        for (String l : r.out().split("\n")) {
            if (!l.isBlank()) {
                out.add(l.strip());
            }
        }
        return out;
    }

    /** {@code capture_remotes} and {@code capture_push_selection}. */
    static Captured capture(Path repo, String branch) {
        var names = remoteNames(repo);
        var remotes = new ArrayList<Map<String, Object>>();
        for (String name : names) {
            if (!validRemoteName(name)) {
                throw unsupportedConfig();
            }
            List<String> urls = configValues(repo, "remote." + name + ".url");
            List<String> pushUrls = configValues(repo, "remote." + name + ".pushurl");
            rejectUrlRewrites(repo, urls);
            rejectUrlRewrites(repo, pushUrls);
            var sanitized = new ArrayList<String>();
            for (String url : urls) {
                try {
                    sanitized.add(sanitizeRemoteUrl(url));
                } catch (SkipException e) {
                    if (e.skip == Skip.AMBIGUOUS) {
                        throw unsupportedConfig();
                    }
                }
            }
            if (sanitized.isEmpty()) {
                if (!pushUrls.isEmpty()) {
                    throw unsupportedConfig();
                }
                continue;
            }
            if (sanitized.size() != urls.size()) {
                throw unsupportedConfig();
            }
            var cleanPush = new ArrayList<String>();
            for (String u : pushUrls) {
                try {
                    cleanPush.add(sanitizeRemoteUrl(u));
                } catch (SkipException e) {
                    throw unsupportedConfig();
                }
            }
            List<String> fetch = configValues(repo, "remote." + name + ".fetch");
            List<String> push = configValues(repo, "remote." + name + ".push");
            for (String spec : fetch) {
                validateRefspec(spec, name, false);
            }
            for (String spec : push) {
                validateRefspec(spec, name, true);
            }
            for (String suffix : List.of(
                    "mirror",
                    "receivepack",
                    "uploadpack",
                    "vcs",
                    "proxy",
                    "tagopt",
                    "prune",
                    "prunetags",
                    "promisor",
                    "partialclonefilter",
                    "skipdefaultupdate",
                    "skipfetchall")) {
                if (!configValues(repo, "remote." + name + "." + suffix).isEmpty()) {
                    throw unsupportedConfig();
                }
            }
            String prefix = "refs/remotes/" + name + "/";
            var tracking = new ArrayList<Map<String, Object>>();
            Result refs = GitCli.run(repo, "for-each-ref", "--format=%(refname)%00%(objectname)%00%(objecttype)%00%(symref)", prefix);
            if (!refs.ok()) {
                throw RpcException.internal("list tracking refs of " + name + " failed: " + refs.err().strip());
            }
            for (String line : refs.out().split("\n")) {
                String[] f = line.split("\0", -1);
                if (f.length < 4
                        || !f[3].isEmpty()
                        || !f[2].equals("commit")
                        || !validRefUnder(f[0], prefix)) {
                    continue;
                }
                var t = new LinkedHashMap<String, Object>();
                t.put("refName", f[0]);
                t.put("sha", f[1]);
                tracking.add(t);
            }
            var r = new LinkedHashMap<String, Object>();
            r.put("name", name);
            r.put("url", sanitized.getFirst());
            if (!cleanPush.isEmpty()) {
                r.put("pushUrl", cleanPush.getFirst());
            }
            if (sanitized.size() > 1) {
                r.put("additionalUrls", new ArrayList<>(sanitized.subList(1, sanitized.size())));
            }
            if (cleanPush.size() > 1) {
                r.put("additionalPushUrls", new ArrayList<>(cleanPush.subList(1, cleanPush.size())));
            }
            r.put("fetchRefspecs", fetch);
            if (!push.isEmpty()) {
                r.put("pushRefspecs", push);
            }
            r.put("trackingRefs", tracking);
            remotes.add(r);
        }
        String branchRemote = configLast(repo, "branch." + branch + ".remote");
        List<String> mergeRefs = configValues(repo, "branch." + branch + ".merge");
        Map<String, Object> upstream = null;
        if (branchRemote != null) {
            if (branchRemote.equals(".")) {
                throw unsupportedConfig();
            }
            if (remotes.stream().anyMatch(r -> r.get("name").equals(branchRemote))) {
                for (String m : mergeRefs) {
                    if (!validRefUnder(m, "refs/heads/")) {
                        throw unsupportedConfig();
                    }
                }
                if (mergeRefs.isEmpty()) {
                    throw unsupportedConfig();
                }
                upstream = new LinkedHashMap<>();
                upstream.put("remote", branchRemote);
                upstream.put("mergeRef", mergeRefs.getFirst());
                if (mergeRefs.size() > 1) {
                    upstream.put("additionalMergeRefs", new ArrayList<>(mergeRefs.subList(1, mergeRefs.size())));
                }
            } else if (!names.contains(branchRemote)) {
                throw unsupportedConfig();
            }
        } else if (!mergeRefs.isEmpty()) {
            throw unsupportedConfig();
        }
        String pushRemote = configLast(repo, "branch." + branch + ".pushRemote");
        String remotePushDefault = configLast(repo, "remote.pushDefault");
        for (String n : Arrays.asList(pushRemote, remotePushDefault)) {
            if (n != null && remotes.stream().noneMatch(r -> r.get("name").equals(n))) {
                throw unsupportedConfig();
            }
        }
        String pushDefault = configLast(repo, "push.default");
        if (pushDefault != null) {
            validatePushDefault(pushDefault);
        }
        return new Captured(remotes, upstream, pushRemote, remotePushDefault, pushDefault);
    }

    // ---- import ----------------------------------------------------------------------------

    static void validateRemoteSnapshotRef(String anchor, String workspaceId) {
        String prefix = "refs/intent/transfer/" + workspaceId + "/remotes/";
        if (!validRefUnder(anchor, prefix)) {
            throw unsupportedConfig();
        }
        String suffix = anchor.substring(prefix.length());
        int slash = suffix.indexOf('/');
        if (slash < 0) {
            throw unsupportedConfig();
        }
        String snapshot = suffix.substring(0, slash);
        String index = suffix.substring(slash + 1);
        try {
            if (!UUID.fromString(snapshot)
                     .toString()
                     .equals(snapshot)
                    || !String.valueOf(Long.parseLong(index)).equals(index)) {
                throw unsupportedConfig();
            }
        } catch (IllegalArgumentException e) {
            throw unsupportedConfig();
        }
    }

    static Map<String, String> bundleAdvertisedRefs(Path checkout, String bundle) {
        Result r = GitCli.run(checkout, "bundle", "list-heads", bundle);
        if (!r.ok()) {
            throw unsupportedConfig();
        }
        var out = new HashMap<String, String>();
        for (String line : r.out().split("\n")) {
            String t = line.strip();
            int sp = t.indexOf(' ');
            if (sp > 0) {
                out.put(t.substring(sp + 1), t.substring(0, sp));
            }
        }
        return out;
    }

    private static void git(Path checkout, String... args) {
        if (!GitCli.run(checkout, args).ok()) {
            throw unsupportedConfig();
        }
    }

    private static void addConfig(Path checkout, String key, String value) {
        git(checkout, "config", "--local", "--add", key, value);
    }

    private static String sanitizeOrFail(String url) {
        try {
            return sanitizeRemoteUrl(url);
        } catch (SkipException e) {
            throw unsupportedConfig();
        }
    }

    /**
     * {@code restore_remotes}: recreate the remotes and fetch their tracking
     * refs from the bundle.
     */
    @SuppressWarnings("unchecked")
    static void restore(Path checkout, String bundle, Map<String, Object> refs,
                        String workspaceId) {
        List<Map<String, Object>> remotes = refs.get("remotes") instanceof List<?> l ? (List<Map<String, Object>>) l : List.of();
        boolean anyTracking = remotes.stream().anyMatch(r -> r.get("trackingRefs") instanceof List<?> t && !t.isEmpty());
        Map<String, String> advertised = anyTracking ? bundleAdvertisedRefs(checkout, bundle) : Map.of();
        var wipShas = new ArrayList<String>();
        if (refs.get("workspaceWipCommitSha") instanceof String w) {
            wipShas.add(w);
        }
        if (refs.get("sandboxes") instanceof List<?> sb) {
            for (Object o : sb) {
                if (o instanceof Map<?, ?> m && m.get("wipCommitSha") instanceof String w) {
                    wipShas.add(w);
                }
            }
        }
        String branch = (String) refs.get("workspaceBranch");
        if (!validRefUnder("refs/heads/" + branch, "refs/heads/")) {
            throw unsupportedConfig();
        }
        Set<String> seen = new HashSet<>();
        for (var remote : remotes) {
            String name = (String) remote.get("name");
            if (name == null || !validRemoteName(name) || !seen.add(name)) {
                throw unsupportedConfig();
            }
            String url = sanitizeOrFail((String) remote.get("url"));
            String pushUrl = remote.get("pushUrl") instanceof String p ? sanitizeOrFail(p) : null;
            var additional = new ArrayList<String>();
            for (String u : AppScopes.strings(remote.get("additionalUrls"))) {
                additional.add(sanitizeOrFail(u));
            }
            var additionalPush = new ArrayList<String>();
            for (String u : AppScopes.strings(remote.get("additionalPushUrls"))) {
                additionalPush.add(sanitizeOrFail(u));
            }
            if (pushUrl == null && !additionalPush.isEmpty()) {
                throw unsupportedConfig();
            }
            List<String> fetchSpecs = remote.get("fetchRefspecs") instanceof List<?> ? AppScopes.strings(remote.get("fetchRefspecs")) : null;
            if (fetchSpecs != null) {
                for (String s : fetchSpecs) {
                    validateRefspec(s, name, false);
                }
            }
            List<String> pushSpecs = AppScopes.strings(remote.get("pushRefspecs"));
            for (String s : pushSpecs) {
                validateRefspec(s, name, true);
            }
            String prefix = "refs/remotes/" + name + "/";
            List<Map<String, Object>> tracking = remote.get("trackingRefs") instanceof List<?> t ? (List<Map<String, Object>>) t : List.of();
            var trackingNames = new HashSet<String>();
            for (var t : tracking) {
                String refName = (String) t.get("refName");
                String sha = (String) t.get("sha");
                if (refName == null || !validRefUnder(refName, prefix) || !trackingNames.add(refName)) {
                    throw unsupportedConfig();
                }
                if (t.get("bundleRef") instanceof String anchor) {
                    validateRemoteSnapshotRef(anchor, workspaceId);
                }
                if (sha == null || !isFullSha(sha) || wipShas.contains(sha)) {
                    throw unsupportedConfig();
                }
                String source = t.get("bundleRef") instanceof String a ? a : refName;
                if (!sha.equals(advertised.get(source))) {
                    throw unsupportedConfig();
                }
            }
            git(checkout, "remote", "add", name, url);
            if (fetchSpecs != null) {
                git(checkout, "config", "--local", "--unset-all", "remote." + name + ".fetch");
                for (String s : fetchSpecs) {
                    addConfig(checkout, "remote." + name + ".fetch", s);
                }
            }
            for (String u : additional) {
                addConfig(checkout, "remote." + name + ".url", u);
            }
            if (pushUrl != null) {
                addConfig(checkout, "remote." + name + ".pushurl", pushUrl);
            }
            for (String u : additionalPush) {
                addConfig(checkout, "remote." + name + ".pushurl", u);
            }
            for (String s : pushSpecs) {
                addConfig(checkout, "remote." + name + ".push", s);
            }
            if (tracking.isEmpty()) {
                continue;
            }
            var args = new ArrayList<String>(List.of("fetch", "--no-tags", "--no-write-fetch-head", "--quiet", bundle));
            for (var t : tracking) {
                String source = t.get("bundleRef") instanceof String a ? a : (String) t.get("refName");
                args.add("+" + source + ":" + t.get("refName"));
            }
            git(checkout, args.toArray(String[]::new));
            for (var t : tracking) {
                if (!t.get("sha").equals(GitCli.commitOf(checkout, (String) t.get("refName")))) {
                    throw unsupportedConfig();
                }
            }
        }
        if (refs.get("workspaceUpstream") instanceof Map<?, ?> up) {
            String remote = (String) up.get("remote");
            String merge = (String) up.get("mergeRef");
            if (remote == null
                    || !seen.contains(remote)
                    || merge == null
                    || !validRefUnder(merge, "refs/heads/")) {
                throw unsupportedConfig();
            }
            List<String> more = AppScopes.strings(up.get("additionalMergeRefs"));
            for (String m : more) {
                if (!validRefUnder(m, "refs/heads/")) {
                    throw unsupportedConfig();
                }
            }
            git(checkout, "config", "branch." + branch + ".remote", remote);
            git(checkout, "config", "branch." + branch + ".merge", merge);
            for (String m : more) {
                addConfig(checkout, "branch." + branch + ".merge", m);
            }
        }
        for (String[] kv : new String[][] {
            {"branch." + branch + ".pushRemote", (String) refs.get("workspacePushRemote")},
            {"remote.pushDefault", (String) refs.get("remotePushDefault")}
        }) {
            if (kv[1] != null) {
                if (!seen.contains(kv[1])) {
                    throw unsupportedConfig();
                }
                addConfig(checkout, kv[0], kv[1]);
            }
        }
        if (refs.get("pushDefault") instanceof String pd) {
            validatePushDefault(pd);
            addConfig(checkout, "push.default", pd);
        }
    }
}
