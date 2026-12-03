package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Stream;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * intent-search: a gitignore-aware walk (the {@code ignore} crate's
 * defaults with {@code require_git(false)}: hidden entries skipped,
 * {@code .gitignore} / {@code .ignore} / {@code .git/info/exclude} and the
 * global excludes file honored), globset-style globs, file-name search and
 * line-oriented content search.
 */
final class FileSearch {
    static final int PREVIEW_MAX_CHARS = 400;
    static final int PREVIEW_LEAD_CHARS = 40;

    private FileSearch() {}

    // ---- gitignore rules -----------------------------------------------------------------------

    /**
     * One compiled ignore file: its directory (relative to the walk root) and
     * rules.
     */
    record Rules(String base, List<Rule> rules) {}

    record Rule(Pattern pattern, boolean negate, boolean dirOnly) {}

    /**
     * Parse gitignore text into rules relative to {@code base} ("" = the walk
     * root).
     */
    static Rules parseIgnore(String base, String text) {
        var rules = new ArrayList<Rule>();
        for (String raw : text.split("\n", -1)) {
            String line = raw.endsWith("\r") ? raw.substring(0, raw.length() - 1) : raw;
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            // Trailing spaces are dropped unless escaped.
            int end = line.length();
            while (end > 0 && line.charAt(end - 1) == ' ' && !(end > 1 && line.charAt(end - 2) == '\\')) {
                end--;
            }
            line = line.substring(0, end);
            if (line.isEmpty()) {
                continue;
            }
            boolean negate = false;
            if (line.startsWith("!")) {
                negate = true;
                line = line.substring(1);
            } else if (line.startsWith("\\!") || line.startsWith("\\#")) {
                line = line.substring(1);
            }
            boolean dirOnly = false;
            if (line.endsWith("/") && line.length() > 1) {
                dirOnly = true;
                line = line.substring(0, line.length() - 1);
            }
            boolean anchored = line.contains("/");
            if (line.startsWith("/")) {
                line = line.substring(1);
            }
            String glob = anchored ? line : "**/" + line;
            try {
                rules.add(new Rule(Pattern.compile(gitGlobToRegex(glob)), negate, dirOnly));
            } catch (PatternSyntaxException e) {
                // an unusable line is skipped, as git does
            }
        }
        return new Rules(base, rules);
    }

    /**
     * A gitignore glob: {@code *} and {@code ?} stop at {@code /}; {@code **}
     * crosses directories.
     */
    static String gitGlobToRegex(String glob) {
        var re = new StringBuilder("^");
        int n = glob.length();
        for (int i = 0; i < n; i++) {
            char c = glob.charAt(i);
            if (c == '*') {
                if (i + 1 < n && glob.charAt(i + 1) == '*') {
                    boolean leadSlash = i == 0 || glob.charAt(i - 1) == '/';
                    boolean trailSlash = i + 2 < n && glob.charAt(i + 2) == '/';
                    if (leadSlash && trailSlash) {
                        re.append("(?:.*/)?");
                        i += 2;
                        continue;
                    }
                    if (leadSlash && i + 2 == n) {
                        re.append(".*");
                        i += 1;
                        continue;
                    }
                    re.append("[^/]*");
                    i += 1;
                    continue;
                }
                re.append("[^/]*");
            } else if (c == '?') {
                re.append("[^/]");
            } else if (c == '[') {
                int close = glob.indexOf(']', i + 2);
                if (close < 0) {
                    re.append("\\[");
                    continue;
                }
                String body = glob.substring(i + 1, close);
                if (body.startsWith("!")) {
                    body = "^" + body.substring(1);
                }
                re.append('[')
                  .append(body.replace("\\", "\\\\").replace("[", "\\["))
                  .append(']');
                i = close;
            } else if (c == '\\' && i + 1 < n) {
                re.append(Pattern.quote(String.valueOf(glob.charAt(++i))));
            } else {
                re.append(Pattern.quote(String.valueOf(c)));
            }
        }
        return re.append("$").toString();
    }

    /**
     * The verdict of {@code rules} (low to high precedence) for {@code rel}:
     * TRUE ignored, FALSE whitelisted, null no match.
     */
    static Boolean verdict(List<Rules> stack, String rel, boolean dir) {
        Boolean result = null;
        for (Rules rs : stack) {
            String local;
            if (rs.base().isEmpty()) {
                local = rel;
            } else if (rel.startsWith(rs.base() + "/")) {
                local = rel.substring(rs.base().length() + 1);
            } else {
                continue;
            }
            for (Rule r : rs.rules()) {
                if (r.dirOnly() && !dir) {
                    continue;
                }
                if (r.pattern()
                     .matcher(local)
                     .matches()) {
                    result = !r.negate();
                }
            }
        }
        return result;
    }

    /**
     * The global excludes file ({@code core.excludesFile}, else {@code
     * ~/.config/git/ignore}).
     */
    static Rules globalRules(Path root) {
        Path file = null;
        var configured = GitCli.run(root, "config", "--path", "--get", "core.excludesFile");
        if (configured.ok() && !configured.out().isBlank()) {
            file = Path.of(configured.out().strip());
        } else {
            String xdg = System.getenv("XDG_CONFIG_HOME");
            Path base = xdg != null && !xdg.isEmpty()
                    ? Path.of(xdg)
                    : PathUtils.homeDir().resolve(".config");
            file = base.resolve("git").resolve("ignore");
        }
        try {
            return parseIgnore("", Files.readString(file));
        } catch (IOException | RuntimeException e) {
            return new Rules("", List.of());
        }
    }

    private static void addFile(List<Rules> stack, String base, Path file) {
        try {
            if (Files.isRegularFile(file)) {
                stack.add(parseIgnore(base, Files.readString(file)));
            }
        } catch (IOException | RuntimeException e) {
            // unreadable ignore file: skipped
        }
    }

    /**
     * Walk the files under {@code root} the way {@code WalkBuilder::new(root)
     * .require_git(false)} does; {@code visit} returns false to stop.
     */
    static void walk(Path root, AtomicBoolean cancel, Predicate<String> visit) {
        var stack = new ArrayList<Rules>();
        stack.add(globalRules(root));
        addFile(stack, "",
                root.resolve(".git")
                    .resolve("info")
                    .resolve("exclude"));
        walkDir(root, "", stack, cancel, visit);
    }

    private static boolean walkDir(Path dir, String rel, List<Rules> parent,
            AtomicBoolean cancel, Predicate<String> visit) {
        var stack = new ArrayList<>(parent);
        addFile(stack, rel, dir.resolve(".gitignore"));
        addFile(stack, rel, dir.resolve(".ignore"));
        List<Path> entries;
        try (Stream<Path> s = Files.list(dir)) {
            entries = s.sorted().toList();
        } catch (IOException | RuntimeException e) {
            return true;
        }
        for (Path e : entries) {
            if (cancel != null && cancel.get()) {
                return false;
            }
            String name = e.getFileName().toString();
            if (name.startsWith(".")) {
                continue;
            }
            String childRel = rel.isEmpty() ? name : rel + "/" + name;
            boolean isDir = Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS);
            if (Boolean.TRUE.equals(verdict(stack, childRel, isDir))) {
                continue;
            }
            if (isDir) {
                if (!walkDir(e, childRel, stack, cancel, visit)) {
                    return false;
                }
            } else if (Files.isRegularFile(e, LinkOption.NOFOLLOW_LINKS)) {
                if (!visit.test(childRel)) {
                    return false;
                }
            }
        }
        return true;
    }

    // ---- globs ---------------------------------------------------------------------------------

    /**
     * globset with {@code literal_separator(false)}: {@code *} also crosses
     * {@code /}.
     */
    static Pattern compileGlob(String glob, boolean caseInsensitive) {
        var re = new StringBuilder("^");
        int n = glob.length();
        int braces = 0;
        for (int i = 0; i < n; i++) {
            char c = glob.charAt(i);
            switch (c) {
                case '*' -> {
                    if (i + 1 < n && glob.charAt(i + 1) == '*') {
                        boolean trailSlash = i + 2 < n && glob.charAt(i + 2) == '/';
                        if ((i == 0 || glob.charAt(i - 1) == '/') && trailSlash) {
                            re.append("(?:.*/)?");
                            i += 2;
                        } else {
                            re.append(".*");
                            i += 1;
                        }
                    } else {
                        re.append(".*");
                    }
                }
                case '?' -> re.append('.');
                case '[' -> {
                    int close = glob.indexOf(']', i + 2);
                    if (close < 0) {
                        throw RpcException.invalidParams("Invalid glob pattern");
                    }
                    String body = glob.substring(i + 1, close);
                    if (body.startsWith("!")) {
                        body = "^" + body.substring(1);
                    }
                    re.append('[')
                      .append(body.replace("\\", "\\\\").replace("[", "\\["))
                      .append(']');
                    i = close;
                }
                case '{' -> {
                    braces++;
                    re.append("(?:");
                }
                case '}' -> {
                    if (braces == 0) {
                        throw RpcException.invalidParams("Invalid glob pattern");
                    }
                    braces--;
                    re.append(')');
                }
                case ',' -> re.append(braces > 0 ? "|" : ",");
                case ']' -> throw RpcException.invalidParams("Invalid glob pattern");
                case '\\' -> {
                    if (i + 1 < n) {
                        re.append(Pattern.quote(String.valueOf(glob.charAt(++i))));
                    }
                }
                default -> re.append(Pattern.quote(String.valueOf(c)));
            }
        }
        if (braces != 0) {
            throw RpcException.invalidParams("Invalid glob pattern");
        }
        try {
            return Pattern.compile(re.append('$').toString(),
                    caseInsensitive ? Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE : 0);
        } catch (PatternSyntaxException e) {
            throw RpcException.invalidParams("Invalid glob pattern");
        }
    }

    static boolean isGlob(String pattern) {
        for (char c : new char[] {'*', '?', '[', ']', '{', '}'}) {
            if (pattern.indexOf(c) >= 0) {
                return true;
            }
        }
        return false;
    }

    // ---- file names ----------------------------------------------------------------------------

    record NameResult(List<String> files, boolean truncated) {}

    /**
     * {@code search_file_names}: a glob (case-insensitive) or a
     * case-insensitive substring.
     */
    static NameResult fileNames(Path root, String pattern, Integer limit,
            AtomicBoolean cancel) {
        Predicate<String> matches;
        if (isGlob(pattern)) {
            Pattern g = compileGlob(pattern, true);
            matches = rel -> g.matcher(rel).matches();
        } else {
            String needle = pattern.toLowerCase(Locale.ROOT);
            matches = rel -> rel.toLowerCase(Locale.ROOT).contains(needle);
        }
        var files = new ArrayList<String>();
        boolean[] truncated = {false};
        walk(root, cancel,
                rel -> {
                    if (!matches.test(rel)) {
                        return true;
                    }
                    if (limit != null && files.size() >= limit) {
                        truncated[0] = true;
                        return false;
                    }
                    files.add(rel);
                    return true;
                });
        return new NameResult(files, truncated[0]);
    }

    // ---- content -------------------------------------------------------------------------------

    record Opts(boolean caseSensitive, boolean regex, List<String> globs,
                Long maxResults, Long maxBytes) {}

    /**
     * {@code parse_opts}: serde defaults; an unusable shape is "Invalid search
     * opts".
     */
    static Opts parseOpts(Object raw) {
        if (raw == null) {
            return new Opts(false, false, List.of(), null, null);
        }
        RpcException bad = RpcException.invalidParams("Invalid search opts");
        if (!(raw instanceof Map<?, ?> m)) {
            throw bad;
        }
        boolean cs = false;
        boolean regex = false;
        var globs = new ArrayList<String>();
        Long max = null;
        if (m.containsKey("caseSensitive")) {
            if (!(m.get("caseSensitive") instanceof Boolean b)) {
                throw bad;
            }
            cs = b;
        }
        if (m.containsKey("regex")) {
            if (!(m.get("regex") instanceof Boolean b)) {
                throw bad;
            }
            regex = b;
        }
        if (m.containsKey("globs")) {
            if (!(m.get("globs") instanceof List<?> l)) {
                throw bad;
            }
            for (Object o : l) {
                if (!(o instanceof String s)) {
                    throw bad;
                }
                globs.add(s);
            }
        }
        if (m.containsKey("maxResults") && m.get("maxResults") != null) {
            if (!(m.get("maxResults") instanceof Long n) || n < 0) {
                throw bad;
            }
            max = n;
        }
        return new Opts(cs, regex, globs, max, null);
    }

    static String windowPreview(String line, int matchChar) {
        int total = line.codePointCount(0, line.length());
        if (total <= PREVIEW_MAX_CHARS) {
            return line;
        }
        int start = Math.min(Math.max(0, matchChar - PREVIEW_LEAD_CHARS), total - PREVIEW_MAX_CHARS);
        int end = start + PREVIEW_MAX_CHARS;
        var out = new StringBuilder();
        if (start > 0) {
            out.append('…');
        }
        int from = line.offsetByCodePoints(0, start);
        int to = line.offsetByCodePoints(0, end);
        out.append(line, from, to);
        if (end < total) {
            out.append('…');
        }
        return out.toString();
    }

    static long jsonStrLen(String s) {
        return NoteReadBounds.jsonLen(s);
    }

    record ContentResult(List<Map<String, Object>> matches, boolean truncated) {}

    /** grep's smart case: insensitive unless the pattern has an uppercase letter. */
    static boolean hasUpper(String s) {
        return s.codePoints().anyMatch(Character::isUpperCase);
    }

    /** {@code search_in_files}. */
    static ContentResult inFiles(Path root, String query, Opts opts,
            AtomicBoolean cancel) {
        Pattern matcher;
        try {
            int flags = 0;
            if (!opts.caseSensitive() && !hasUpper(query)) {
                flags |= Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE;
            }
            matcher = Pattern.compile(opts.regex() ? query : Pattern.quote(query), flags);
        } catch (PatternSyntaxException e) {
            throw RpcException.invalidParams("Invalid regex");
        }
        var matches = new ArrayList<Map<String, Object>>();
        if (query.isEmpty()) {
            return new ContentResult(matches, false);
        }
        var globs = new ArrayList<Pattern>();
        for (String g : opts.globs()) {
            globs.add(compileGlob(g, false));
        }
        boolean[] truncated = {false};
        long[] bytes = {0};
        walk(
                root,
                cancel,
                rel -> {
                    if (truncated[0]) {
                        return false;
                    }
                    if (!globs.isEmpty() && globs.stream().noneMatch(g -> g.matcher(rel).matches())) {
                        return true;
                    }
                    byte[] data;
                    try {
                        data = Files.readAllBytes(root.resolve(rel));
                    } catch (IOException | OutOfMemoryError e) {
                        return true;
                    }
                    int lineNo = 0;
                    int start = 0;
                    while (start <= data.length) {
                        if (cancel != null && cancel.get()) {
                            return false;
                        }
                        int nl = start;
                        while (nl < data.length && data[nl] != '\n') {
                            nl++;
                        }
                        if (start == data.length && nl == start) {
                            break;
                        }
                        lineNo++;
                        int end = nl > start && data[nl - 1] == '\r'
                                ? nl - 1
                                : nl;
                        String full = new String(data, start, end - start, StandardCharsets.UTF_8);
                        Matcher m = matcher.matcher(full);
                        if (m.find()) {
                            if (opts.maxResults() != null && matches.size() >= opts.maxResults()) {
                                truncated[0] = true;
                                return false;
                            }
                            int col = full.codePointCount(0, m.start()) + 1;
                            int lead = 0;
                            while (lead < full.length() && Character.isWhitespace(full.charAt(lead))) {
                                lead++;
                            }
                            String trimmed = SkillService.rustTrim(full);
                            var found = new LinkedHashMap<String, Object>();
                            found.put("file", rel);
                            found.put("line", (long) lineNo);
                            found.put("col", (long) col);
                            found.put("preview", windowPreview(trimmed, Math.max(0, (col - 1) - lead)));
                            if (opts.maxBytes() != null) {
                                long size = 36 + 40 + jsonStrLen(rel) + jsonStrLen((String) found.get("preview"));
                                if (bytes[0] + size > opts.maxBytes()) {
                                    truncated[0] = true;
                                    return false;
                                }
                                bytes[0] += size;
                            }
                            matches.add(found);
                        }
                        start = nl + 1;
                    }
                    return true;
                });
        return new ContentResult(matches, truncated[0]);
    }

    static final List<String> SYMBOL_KEYWORDS = List.of(
            "fn",
            "struct",
            "enum",
            "trait",
            "impl",
            "type",
            "const",
            "static",
            "mod",
            "class",
            "def",
            "function",
            "interface",
            "module");

    /** {@code extract_symbol}: the identifier after a definition keyword. */
    static String extractSymbol(String line) {
        String[] tokens = line.split("[\\s(]", -1);
        for (int i = 0; i < tokens.length; i++) {
            if (SYMBOL_KEYWORDS.contains(tokens[i]) && i + 1 < tokens.length) {
                var name = new StringBuilder();
                for (int cp : tokens[i + 1].codePoints().toArray()) {
                    if (!Character.isLetterOrDigit(cp) && cp != '_') {
                        break;
                    }
                    name.appendCodePoint(cp);
                }
                if (!name.isEmpty()) {
                    return name.toString();
                }
            }
        }
        return null;
    }
}
