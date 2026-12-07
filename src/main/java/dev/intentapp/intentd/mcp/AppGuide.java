package dev.intentapp.intentd.mcp;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * On-demand Assistant app guide served through {@code ws.help("guide")} /
 * {@code ws.help("guide.<section>")} / {@code ws.help("guide <words>")}
 * (intentd #4095, #4122).
 */
public final class AppGuide {
    private static final int SEARCH_CHAR_CAP = 12_000;
    private static final Set<String> STOP_WORDS = Set.of(
            "a",
            "an",
            "and",
            "are",
            "as",
            "at",
            "be",
            "by",
            "do",
            "for",
            "from",
            "how",
            "i",
            "in",
            "is",
            "it",
            "of",
            "on",
            "or",
            "the",
            "this",
            "to",
            "what",
            "when",
            "where",
            "with");

    private record Section(String slug, String heading, String body) {}

    private static volatile Parsed parsed;

    private record Parsed(String preamble, List<Section> sections, Map<String, Section> bySlug) {}

    private AppGuide() {}

    private static Parsed load() {
        Parsed p = parsed;
        if (p != null) {
            return p;
        }
        String raw = "";
        try (InputStream in = AppGuide.class.getResourceAsStream("/dev/intentapp/intentd/assistant/assistant-app-guide.md")) {
            if (in != null) {
                raw = stripComments(new String(in.readAllBytes(), StandardCharsets.UTF_8)).strip();
            }
        } catch (IOException ignored) {
            raw = "";
        }
        var preamble = new StringBuilder();
        var sections = new ArrayList<Section>();
        var bySlug = new LinkedHashMap<String, Section>();
        String curHeading = null;
        var curBody = new StringBuilder();
        for (String line : raw.split("\n", -1)) {
            if (line.startsWith("## ")) {
                if (curHeading != null) {
                    addSection(sections, bySlug, curHeading,
                            curBody.toString().strip());
                }
                curHeading = line.substring(3).strip();
                curBody.setLength(0);
                curBody.append(line).append('\n');
            } else if (curHeading == null) {
                preamble.append(line).append('\n');
            } else {
                curBody.append(line).append('\n');
            }
        }
        if (curHeading != null) {
            addSection(sections, bySlug, curHeading,
                    curBody.toString().strip());
        }
        p = new Parsed(preamble.toString().strip(),
                List.copyOf(sections), bySlug);
        parsed = p;
        return p;
    }

    private static void addSection(List<Section> sections, Map<String, Section> bySlug, String heading,
            String body) {
        String base = slugify(heading);
        String slug = base;
        int n = 2;
        while (bySlug.containsKey(slug)) {
            slug = base + "-" + n++;
        }
        var sec = new Section(slug, heading, body);
        sections.add(sec);
        bySlug.put(slug, sec);
    }

    static String slugify(String heading) {
        var sb = new StringBuilder();
        boolean dash = false;
        for (int i = 0; i < heading.length(); i++) {
            char c = Character.toLowerCase(heading.charAt(i));
            if ((c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')) {
                sb.append(c);
                dash = false;
            } else if (!dash && !sb.isEmpty()) {
                sb.append('-');
                dash = true;
            }
        }
        while (!sb.isEmpty() && sb.charAt(sb.length() - 1) == '-') {
            sb.setLength(sb.length() - 1);
        }
        return sb.isEmpty() ? "section" : sb.toString();
    }

    private static String stripComments(String source) {
        var text = new StringBuilder();
        String rest = source;
        while (true) {
            int open = rest.indexOf("<!--");
            if (open < 0) {
                break;
            }
            text.append(rest, 0, open);
            int close = rest.indexOf("-->", open + 4);
            if (close < 0) {
                rest = "";
                break;
            }
            rest = rest.substring(close + 3);
        }
        text.append(rest);
        return text.toString();
    }

    /** {@code ws.help("guide")}: preamble plus section slug index. */
    public static String index() {
        Parsed p = load();
        var sb = new StringBuilder();
        if (!p.preamble().isEmpty()) {
            sb.append(p.preamble()).append("\n\n");
        }
        sb.append("App guide sections — call ws.help(\"guide.<slug>\") for one section, or ws.help(\"guide <words>\") to search:\n");
        for (Section s : p.sections()) {
            sb.append("- guide.")
              .append(s.slug())
              .append(" — ")
              .append(s.heading())
              .append('\n');
        }
        return sb.toString().strip();
    }

    /** {@code ws.help("guide.<slug>")}: return one section or null if unknown. */
    public static String section(String slug) {
        Parsed p = load();
        Section sec = p.bySlug().get(slug.toLowerCase(Locale.ROOT).strip());
        return sec == null ? null : sec.body();
    }

    /**
     * {@code ws.help("guide <words>")}: whole-section search ranked by heading
     * matches then density (#4122).
     */
    public static String search(String query) {
        Parsed p = load();
        List<String> rawWords = tokenize(query);
        List<String> words = rawWords.stream()
                .filter(w -> !STOP_WORDS.contains(w))
                .toList();
        if (words.isEmpty()) {
            words = rawWords;
        }
        if (words.isEmpty()) {
            return index();
        }
        record Match(Section sec, int headingHits, double density,
                     boolean isPreamble) {}
        var matches = new ArrayList<Match>();
        if (!p.preamble().isEmpty()) {
            List<String> preTokens = tokenize(p.preamble());
            if (containsAll(preTokens, words)) {
                matches.add(new Match(new Section("overview", "Overview", p.preamble()),
                        words.size(), 1.0, true));
            }
        }
        for (Section sec : p.sections()) {
            List<String> bodyTokens = tokenize(sec.body());
            if (!containsAll(bodyTokens, words)) {
                continue;
            }
            List<String> headingTokens = tokenize(sec.heading());
            int hHits = 0;
            for (String w : words) {
                if (matchesAny(headingTokens, w)) {
                    hHits++;
                }
            }
            int totalHits = 0;
            for (String t : bodyTokens) {
                for (String w : words) {
                    if (wordMatches(t, w)) {
                        totalHits++;
                        break;
                    }
                }
            }
            double density = bodyTokens.isEmpty() ? 0.0 : (double) totalHits / bodyTokens.size();
            matches.add(new Match(sec, hHits, density, false));
        }
        if (matches.isEmpty()) {
            return "No app guide sections matched \"" + query.strip() + "\". Call ws.help(\"guide\") to list all sections.";
        }
        matches.sort(Comparator.comparing((Match m) -> !m.isPreamble())
                .thenComparing(Comparator.comparingInt(Match::headingHits).reversed())
                .thenComparing(Comparator.comparingDouble(Match::density).reversed()));
        var out = new StringBuilder();
        var overflow = new ArrayList<Section>();
        for (int i = 0; i < matches.size(); i++) {
            Match m = matches.get(i);
            String body = m.sec().body();
            boolean firstHeadingMatch = i == 0 && (m.isPreamble() || m.headingHits() > 0);
            if (firstHeadingMatch || out.length() + body.length() + 2 <= SEARCH_CHAR_CAP) {
                if (!out.isEmpty()) {
                    out.append("\n\n");
                }
                out.append(body);
            } else {
                overflow.add(m.sec());
            }
        }
        if (!overflow.isEmpty()) {
            if (!out.isEmpty()) {
                out.append("\n\n");
            }
            out.append("Additional matching sections (call ws.help(\"guide.<slug>\")):\n");
            for (Section s : overflow) {
                out.append("- guide.")
                   .append(s.slug())
                   .append(" — ")
                   .append(s.heading())
                   .append('\n');
            }
        }
        return out.toString().strip();
    }

    private static List<String> tokenize(String text) {
        var out = new ArrayList<String>();
        var cur = new StringBuilder();
        for (int i = 0; i < text.length(); i++) {
            char c = Character.toLowerCase(text.charAt(i));
            if ((c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')) {
                cur.append(c);
            } else if (!cur.isEmpty()) {
                out.add(cur.toString());
                cur.setLength(0);
            }
        }
        if (!cur.isEmpty()) {
            out.add(cur.toString());
        }
        return out;
    }

    private static boolean wordMatches(String token, String queryWord) {
        return token.equals(queryWord) || (queryWord.length() >= 4 && token.startsWith(queryWord));
    }

    private static boolean matchesAny(List<String> tokens, String queryWord) {
        for (String t : tokens) {
            if (wordMatches(t, queryWord)) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsAll(List<String> tokens, List<String> words) {
        for (String w : words) {
            if (!matchesAny(tokens, w)) {
                return false;
            }
        }
        return true;
    }
}
