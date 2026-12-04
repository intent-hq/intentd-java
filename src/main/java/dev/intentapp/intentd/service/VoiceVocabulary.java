package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Workspace vocabulary for dictation biasing ({@code intent-voice}'s
 * {@code extract.rs} and {@code context.rs}, {@code workspace_vocabulary.rs}):
 * identifier-shaped and rare words of the workspace's README/AGENTS files and
 * its spec, ranked by {@code rarity × salience × usefulness}. Rust's Unicode
 * character classes are kept: {@code is_alphanumeric}, {@code is_alphabetic},
 * {@code is_uppercase}/{@code is_lowercase} and White_Space.
 *
 * <p>The embedded frequency list {@code en_50k_zipf.txt} is derived from Peter
 * Norvig's Google Books word counts (Google Books Ngram corpus, CC BY 3.0);
 * see the asset header. Port difference: the derived terms are not cached
 * (intentd caches them per workspace by file metadata; the result is the same).
 */
final class VoiceVocabulary {
    static final int MAX_KEYTERMS = 100;
    static final int MAX_KEYTERM_CHARS = 50;
    static final int MAX_ELEVENLABS_KEYTERM_CHARS = 49;
    static final int MAX_ELEVENLABS_KEYTERM_WORDS = 5;
    static final String OPENAI_STYLE_HINT = "Technical dictation in a software-engineering app; preserve code identifiers and file paths verbatim.";
    static final int DEFAULT_MAX_TERMS = 50;

    private static final int MIN_TERM_CHARS = 3;
    private static final int RARE_MAX_BAND = 3;
    private static final long MAX_SOURCE_FILE_BYTES = 1024 * 1024;
    private static final long MAX_TOTAL_SOURCE_BYTES = 4 * 1024 * 1024;
    private static final int MAX_DIRS_PER_LEVEL = 256;
    private static final List<String> SOURCE_FILE_NAMES = List.of("README.md", "AGENTS.md");
    private static final Set<String> SKIP_DIRS = Set.of("node_modules", "target");

    private static volatile Map<String, Integer> zipf;

    private VoiceVocabulary() {}

    // ------------------------------------------------------- char classes

    static boolean alphabetic(int c) {
        return Character.isAlphabetic(c);
    }

    static boolean numeric(int c) {
        int t = Character.getType(c);
        return t == Character.DECIMAL_DIGIT_NUMBER || t == Character.LETTER_NUMBER || t == Character.OTHER_NUMBER;
    }

    static boolean alphanumeric(int c) {
        return alphabetic(c) || numeric(c);
    }

    static boolean upper(int c) {
        return Character.isUpperCase(c);
    }

    static boolean lower(int c) {
        return Character.isLowerCase(c);
    }

    static int count(String s) {
        return s.codePointCount(0, s.length());
    }

    static String lowerString(String s) {
        return s.toLowerCase(Locale.ROOT);
    }

    // --------------------------------------------------------- context.rs

    /** {@code merge_keyterms}. */
    static List<String> mergeKeyterms(List<String> vocabulary, List<String> request) {
        var seen = new HashSet<String>();
        var out = new ArrayList<String>();
        var all = new ArrayList<String>(vocabulary);
        all.addAll(request);
        for (String term : all) {
            String t = SkillService.rustTrim(term);
            if (t.isEmpty() || count(t) > MAX_KEYTERM_CHARS) {
                continue;
            }
            if (!seen.add(lowerString(t))) {
                continue;
            }
            out.add(t);
            if (out.size() >= MAX_KEYTERMS) {
                break;
            }
        }
        return out;
    }

    private static String sanitizeKeyterm(String term) {
        var b = new StringBuilder();
        term.codePoints()
            .filter(c -> "<>{}[]\\".indexOf(c) < 0)
            .forEach(b::appendCodePoint);
        return String.join(" ", SkillService.splitWhitespace(b.toString()));
    }

    /** {@code sanitize_keyterms}: the ElevenLabs Scribe v2 rules. */
    static List<String> sanitizeKeyterms(List<String> keyterms) {
        var seen = new HashSet<String>();
        var out = new ArrayList<String>();
        for (String term : keyterms) {
            String s = sanitizeKeyterm(term);
            if (s.isEmpty() || count(s) > MAX_ELEVENLABS_KEYTERM_CHARS || SkillService.splitWhitespace(s).size() > MAX_ELEVENLABS_KEYTERM_WORDS) {
                continue;
            }
            if (!seen.add(lowerString(s))) {
                continue;
            }
            out.add(s);
        }
        return out;
    }

    /** {@code compose_prompt}. */
    static String composePrompt(List<String> keyterms, String requestPrompt) {
        var prompt = new StringBuilder(OPENAI_STYLE_HINT);
        if (!keyterms.isEmpty()) {
            prompt.append(" Vocabulary: ")
                  .append(String.join(", ", keyterms))
                  .append('.');
        }
        if (requestPrompt != null) {
            String t = SkillService.rustTrim(requestPrompt);
            if (!t.isEmpty()) {
                prompt.append(' ').append(t);
            }
        }
        return prompt.toString();
    }

    // --------------------------------------------------------- extract.rs

    private static Map<String, Integer> zipf() {
        Map<String, Integer> m = zipf;
        if (m != null) {
            return m;
        }
        synchronized (VoiceVocabulary.class) {
            if (zipf != null) {
                return zipf;
            }
            var map = new HashMap<String, Integer>(65536);
            try (InputStream in = VoiceVocabulary.class.getResourceAsStream("/dev/intentapp/intentd/voice/en_50k_zipf.txt")) {
                String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
                int band = 1;
                for (String line : lines(text)) {
                    if (line.isEmpty() || line.startsWith("#")) {
                        continue;
                    }
                    if (line.startsWith("=")) {
                        try {
                            band = Integer.parseInt(line.substring(1));
                        } catch (NumberFormatException e) {
                            band = 1;
                        }
                    } else {
                        map.put(line, band);
                    }
                }
            } catch (IOException | NullPointerException e) {
                throw new IllegalStateException("embedded frequency list missing", e);
            }
            zipf = map;
            return map;
        }
    }

    static Integer zipfBand(String lowerWord) {
        return zipf().get(lowerWord);
    }

    /** Rust {@code str::lines}: split on LF, drop one trailing CR. */
    static List<String> lines(String text) {
        var out = new ArrayList<String>();
        int start = 0;
        while (start < text.length()) {
            int nl = text.indexOf('\n', start);
            int end = nl < 0 ? text.length() : nl;
            String line = text.substring(start, end);
            if (line.endsWith("\r")) {
                line = line.substring(0, line.length() - 1);
            }
            out.add(line);
            if (nl < 0) {
                break;
            }
            start = nl + 1;
        }
        return out;
    }

    private static final class TermStats {
        double weighted;
        final TreeSet<Integer> sources = new TreeSet<>();
        final Map<String, int[]> spellings = new HashMap<>();
        final int firstIdx;

        TermStats(int firstIdx) {
            this.firstIdx = firstIdx;
        }

        /** Most frequent spelling; then earliest; then byte order. */
        String bestSpelling() {
            String best = null;
            int[] bv = null;
            for (var e : spellings.entrySet()) {
                int[] v = e.getValue();
                if (best == null
                        || v[0] > bv[0]
                        || (v[0] == bv[0]
                                && (v[1] < bv[1] || (v[1] == bv[1] && byteCompare(e.getKey(), best) < 0)))) {
                    best = e.getKey();
                    bv = v;
                }
            }
            return best;
        }
    }

    /** Rust {@code str} ordering: UTF-8 byte order. */
    static int byteCompare(String a, String b) {
        return Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    private record Ranked(double score, int firstIdx, String spelling) {}

    /** {@code extract_vocabulary}: markdown sources, best terms first. */
    static List<String> extract(List<String> markdownSources, int maxTerms) {
        if (maxTerms == 0) {
            return List.of();
        }
        var stats = new HashMap<String, TermStats>();
        int[] next = {0};
        for (int i = 0; i < markdownSources.size(); i++) {
            int sourceIdx = i;
            scanMarkdown(markdownSources.get(i), (token, weight) -> record(stats, token, weight, sourceIdx, next));
        }
        var ranked = new ArrayList<Ranked>();
        for (var e : stats.entrySet()) {
            TermStats term = e.getValue();
            String spelling = term.bestSpelling();
            Double rarity = candidateRarity(spelling, e.getKey());
            if (rarity == null) {
                continue;
            }
            double salience = (1.0 + Math.log(term.weighted)) * (1.0 + Math.log(term.sources.size()));
            ranked.add(new Ranked(rarity * salience * usefulness(spelling), term.firstIdx, spelling));
        }
        ranked.sort((a, b) -> {
            int c = Double.compare(b.score, a.score);
            if (c == 0) {
                c = Integer.compare(a.firstIdx, b.firstIdx);
            }
            if (c == 0) {
                c = byteCompare(a.spelling, b.spelling);
            }
            return c;
        });
        var out = new ArrayList<String>();
        for (int i = 0;
             i < ranked.size() && i < maxTerms;
             i++) {
            out.add(ranked.get(i).spelling);
        }
        return out;
    }

    private interface Sink {
        void accept(String token, double weight);
    }

    private static void record(Map<String, TermStats> stats, String token, double weight,
            int sourceIdx, int[] next) {
        int n = count(token);
        if (n < MIN_TERM_CHARS || n > MAX_KEYTERM_CHARS) {
            return;
        }
        if (excludedShape(token)) {
            return;
        }
        String lower = lowerString(token);
        if (candidateRarity(token, lower) == null) {
            return;
        }
        int idx = next[0]++;
        TermStats entry = stats.computeIfAbsent(lower, k -> new TermStats(idx));
        entry.weighted += weight;
        entry.sources.add(sourceIdx);
        entry.spellings.computeIfAbsent(token, k -> new int[] {0, idx})[0]++;
    }

    private static void scanMarkdown(String text, Sink sink) {
        boolean inFence = false;
        for (String line : lines(text)) {
            String trimmed = SkillService.rustTrimStart(line);
            if (trimmed.startsWith("```") || trimmed.startsWith("~~~")) {
                inFence = !inFence;
                continue;
            }
            if (inFence) {
                scanChunks(line, 1.5, sink);
                continue;
            }
            boolean heading = isHeading(trimmed);
            String stripped = stripLinkTargets(line);
            String[] parts = stripped.split("`", -1);
            for (int i = 0; i < parts.length; i++) {
                double weight = i % 2 == 1 ? 1.5 : heading ? 2.0 : 1.0;
                scanChunks(parts[i], weight, sink);
            }
        }
    }

    static boolean isHeading(String trimmed) {
        int hashes = 0;
        while (hashes < trimmed.length() && trimmed.charAt(hashes) == '#') {
            hashes++;
        }
        return hashes >= 1
                && hashes <= 6
                && (hashes == trimmed.length() || trimmed.charAt(hashes) == ' ');
    }

    static String stripLinkTargets(String line) {
        var out = new StringBuilder();
        String rest = line;
        int i;
        while ((i = rest.indexOf("](")) >= 0) {
            out.append(rest, 0, i + 1);
            String after = rest.substring(i + 2);
            int j = after.indexOf(')');
            if (j >= 0) {
                rest = after.substring(j + 1);
            } else {
                rest = "";
                break;
            }
        }
        out.append(rest);
        return out.toString();
    }

    private static void scanChunks(String text, double weight, Sink sink) {
        for (String chunk : SkillService.splitWhitespace(text)) {
            if (chunk.contains("://") || chunk.contains("@") || chunk.startsWith("www.")) {
                continue;
            }
            var cur = new StringBuilder();
            int k = 0;
            while (k < chunk.length()) {
                int c = chunk.codePointAt(k);
                k += Character.charCount(c);
                if (alphanumeric(c)
                        || c == '-'
                        || c == '_'
                        || c == '.') {
                    cur.appendCodePoint(c);
                } else {
                    emit(cur, weight, sink);
                }
            }
            emit(cur, weight, sink);
        }
    }

    private static void emit(StringBuilder cur, double weight, Sink sink) {
        if (cur.isEmpty()) {
            return;
        }
        String s = cur.toString();
        int a = 0;
        int b = s.length();
        while (a < b && ".-_".indexOf(s.charAt(a)) >= 0) {
            a++;
        }
        while (b > a && ".-_".indexOf(s.charAt(b - 1)) >= 0) {
            b--;
        }
        if (a < b) {
            sink.accept(s.substring(a, b), weight);
        }
        cur.setLength(0);
    }

    static boolean excludedShape(String token) {
        if (token.codePoints().noneMatch(VoiceVocabulary::alphabetic)) {
            return true;
        }
        if (hexish(token) || uuid(token)) {
            return true;
        }
        if (!token.contains(".")) {
            return false;
        }
        for (String seg : token.split("\\.", -1)) {
            if (count(seg) < 2) {
                return true;
            }
        }
        return false;
    }

    private static boolean asciiHex(int c) {
        return (c >= '0' && c <= '9')
                || (c >= 'a' && c <= 'f')
                || (c >= 'A' && c <= 'F');
    }

    static boolean hexish(String token) {
        boolean allHex = token.codePoints().allMatch(VoiceVocabulary::asciiHex);
        int bytes = token.getBytes(StandardCharsets.UTF_8).length;
        if (allHex && bytes >= 7 && token.chars().anyMatch(c -> c >= '0' && c <= '9')) {
            return true;
        }
        return (token.startsWith("0x") || token.startsWith("0X"))
                && bytes > 2
                && token.substring(2)
                        .codePoints()
                        .allMatch(VoiceVocabulary::asciiHex);
    }

    static boolean uuid(String token) {
        byte[] b = token.getBytes(StandardCharsets.UTF_8);
        if (b.length != 36) {
            return false;
        }
        for (int i = 0; i < 36; i++) {
            boolean ok = i == 8
                            || i == 13
                            || i == 18
                            || i == 23
                    ? b[i] == '-'
                    : asciiHex(b[i] & 0xff);
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    /** {@code candidate_rarity}: null when not a candidate. */
    static Double candidateRarity(String spelling, String lower) {
        boolean sep = spelling.chars().anyMatch(c -> c == '-' || c == '_' || c == '.');
        boolean digit = spelling.chars().anyMatch(c -> c >= '0' && c <= '9');
        int first = spelling.isEmpty() ? 0 : Character.charCount(spelling.codePointAt(0));
        boolean camel = spelling.substring(first)
                                .codePoints()
                                .anyMatch(VoiceVocabulary::upper)
                && spelling.codePoints().anyMatch(VoiceVocabulary::lower);
        if (sep || digit || camel) {
            if (naturalCompound(spelling)) {
                return null;
            }
            int min = Integer.MAX_VALUE;
            for (String seg : alphaSegments(spelling)) {
                Integer band = zipfBand(seg);
                min = Math.min(min, band == null ? 0 : band);
            }
            if (min == Integer.MAX_VALUE) {
                min = 0;
            }
            return (double) (8 - Math.min(min, 7));
        }
        Integer band = zipfBand(lower);
        int b = band == null ? 0 : band;
        if (b > RARE_MAX_BAND) {
            return null;
        }
        return (double) (8 - b);
    }

    static boolean naturalCompound(String token) {
        if (!token.contains("-") || !token.codePoints().allMatch(c -> c == '-' || lower(c))) {
            return false;
        }
        for (String seg : token.split("-", -1)) {
            Integer band = seg.isEmpty() ? null : zipfBand(seg);
            if (band == null || band <= RARE_MAX_BAND) {
                return false;
            }
        }
        return true;
    }

    static List<String> alphaSegments(String token) {
        int[] chars = token.codePoints().toArray();
        var segs = new ArrayList<String>();
        var cur = new StringBuilder();
        for (int i = 0; i < chars.length; i++) {
            int c = chars[i];
            if (!alphabetic(c)) {
                flush(cur, segs);
                continue;
            }
            if (i > 0) {
                int prev = chars[i - 1];
                boolean hump = (lower(prev) && upper(c))
                        || (upper(prev)
                                && upper(c)
                                && i + 1 < chars.length
                                && lower(chars[i + 1]));
                if (hump) {
                    flush(cur, segs);
                }
            }
            cur.append(charLower(c));
        }
        flush(cur, segs);
        return segs;
    }

    /** {@code char::to_lowercase} of one char (no final-sigma context). */
    static String charLower(int c) {
        if (c == 0x130) {
            return "i̇";
        }
        return new String(Character.toChars(Character.toLowerCase(c)));
    }

    private static void flush(StringBuilder cur, List<String> segs) {
        if (count(cur.toString()) >= 2) {
            segs.add(cur.toString());
        }
        cur.setLength(0);
    }

    static double usefulness(String spelling) {
        int n = count(spelling);
        double factor = 1.0;
        if (n > 24) {
            factor *= 24.0 / n;
        }
        long seps = spelling.chars()
                            .filter(c -> c == '-' || c == '_' || c == '.')
                            .count();
        if (seps >= 3) {
            factor *= 0.5;
        }
        boolean vowel = lowerString(spelling)
                .chars()
                .anyMatch(c -> "aeiouy".indexOf(c) >= 0);
        if (n >= 5 && !vowel) {
            factor *= 0.5;
        }
        return factor;
    }

    // ------------------------------------------------ workspace sources

    private static List<Path> childDirs(Path dir) {
        var names = new ArrayList<String>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
            for (Path p : ds) {
                if (!Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                String n = p.getFileName().toString();
                if (!n.startsWith(".") && !SKIP_DIRS.contains(n)) {
                    names.add(n);
                }
            }
        } catch (IOException | RuntimeException e) {
            return List.of();
        }
        names.sort(VoiceVocabulary::byteCompare);
        var out = new ArrayList<Path>();
        for (int i = 0;
             i < names.size() && i < MAX_DIRS_PER_LEVEL;
             i++) {
            out.add(dir.resolve(names.get(i)));
        }
        return out;
    }

    /** The README/AGENTS files at the root and two levels below it. */
    static List<String> sources(Path root) {
        var candidates = new ArrayList<Path>();
        for (String n : SOURCE_FILE_NAMES) {
            candidates.add(root.resolve(n));
        }
        for (Path top : childDirs(root)) {
            for (String n : SOURCE_FILE_NAMES) {
                candidates.add(top.resolve(n));
            }
            for (Path child : childDirs(top)) {
                for (String n : SOURCE_FILE_NAMES) {
                    candidates.add(child.resolve(n));
                }
            }
        }
        var out = new ArrayList<String>();
        long total = 0;
        for (Path p : candidates) {
            long size;
            try {
                if (!Files.isRegularFile(p)) {
                    continue;
                }
                size = Files.size(p);
            } catch (IOException e) {
                continue;
            }
            if (size > MAX_SOURCE_FILE_BYTES) {
                continue;
            }
            if (total + size > MAX_TOTAL_SOURCE_BYTES) {
                break;
            }
            byte[] bytes;
            try {
                bytes = Files.readAllBytes(p);
            } catch (IOException e) {
                continue;
            }
            var dec = StandardCharsets.UTF_8.newDecoder();
            String text;
            try {
                text = dec.decode(ByteBuffer.wrap(bytes)).toString();
            } catch (CharacterCodingException e) {
                continue;
            }
            total += bytes.length;
            out.add(text);
        }
        return out;
    }
}
