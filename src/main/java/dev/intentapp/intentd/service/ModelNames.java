package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * intentd's {@code usage_stats} model-family naming: a host-specific model id
 * or display string resolves to {@code "{Family} {version}[ {Variant}]"}.
 */
final class ModelNames {
    private ModelNames() {}

    private static final String[][] FAMILIES = {
        {"opus", "Opus"},
        {"sonnet", "Sonnet"},
        {"haiku", "Haiku"},
        {"fable", "Fable"},
        {"gemini", "Gemini"},
        {"grok", "Grok"},
        {"gpt", "GPT"},
        {"deepseek", "DeepSeek"},
        {"qwen", "Qwen"},
        {"kimi", "Kimi"},
        {"glm", "GLM"},
    };

    private static final String[][] VARIANTS = {
        {"pro", "Pro"},
        {"flash", "Flash"},
        {"mini", "Mini"},
        {"nano", "Nano"},
        {"turbo", "Turbo"},
        {"codex", "Codex"},
    };

    static String asciiLower(String s) {
        var sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            sb.append(c >= 'A' && c <= 'Z'
                    ? (char) (c + 32)
                    : c);
        }
        return sb.toString();
    }

    static boolean asciiEqIgnoreCase(String a, String b) {
        return a.length() == b.length() && asciiLower(a).equals(asciiLower(b));
    }

    private static String stripBracketSuffix(String base) {
        base = SkillService.rustTrimEnd(base);
        while (base.endsWith("]")) {
            String rest = base.substring(0, base.length() - 1);
            int open = rest.lastIndexOf('[');
            if (open < 0) {
                break;
            }
            base = SkillService.rustTrimEnd(base.substring(0, open));
        }
        return base;
    }

    private static boolean asciiAlpha(char c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z');
    }

    private static boolean asciiDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static List<String> splitGluedDigits(String token) {
        var parts = new ArrayList<String>();
        int start = 0;
        for (int i = 1; i < token.length(); i++) {
            if (asciiAlpha(token.charAt(i - 1)) && asciiDigit(token.charAt(i))) {
                parts.add(token.substring(start, i));
                start = i;
            }
        }
        parts.add(token.substring(start));
        return parts;
    }

    /**
     * {@code extract_version}: the version string and how many tokens it
     * consumed.
     */
    private static Object[] extractVersion(List<String> tokens) {
        var parts = new ArrayList<String>();
        int consumed = 0;
        for (String t : tokens) {
            boolean numeric = !t.isEmpty() && t.chars().allMatch(c -> asciiDigit((char) c) || c == '.');
            boolean alnumVersion = !numeric
                    && !t.isEmpty()
                    && asciiDigit(t.charAt(0))
                    && t.chars().allMatch(c -> asciiDigit((char) c) || asciiAlpha((char) c) || c == '.');
            if ((!numeric && !alnumVersion)
                    || (numeric && t.length() >= 6 && !t.contains("."))) {
                break;
            }
            parts.add(t);
            consumed++;
            if (t.contains(".") || alnumVersion || parts.size() == 2) {
                break;
            }
        }
        return new Object[] {parts.isEmpty() ? null : String.join(".", parts), consumed};
    }

    /** {@code known_family_model_name}. */
    static String knownFamilyModelName(String raw) {
        String trimmed = SkillService.rustTrim(raw);
        int slash = trimmed.lastIndexOf('/');
        String base = slash >= 0 ? trimmed.substring(slash + 1) : trimmed;
        base = stripBracketSuffix(base);
        String lower = asciiLower(base);
        var tokens = new ArrayList<String>();
        for (String t : lower.split("[-_ :@]", -1)) {
            if (!t.isEmpty()) {
                tokens.addAll(splitGluedDigits(t));
            }
        }
        for (String[] family : FAMILIES) {
            int idx = tokens.indexOf(family[0]);
            if (idx >= 0) {
                var rest = tokens.subList(idx + 1, tokens.size());
                Object[] v = extractVersion(rest);
                String name = v[0] == null ? family[1] : family[1] + " " + v[0];
                var after = rest.subList((int) v[1], rest.size());
                if (!after.isEmpty()) {
                    for (String[] variant : VARIANTS) {
                        if (variant[0].equals(after.getFirst())) {
                            name = name + " " + variant[1];
                            break;
                        }
                    }
                }
                return name;
            }
        }
        return null;
    }

    /**
     * {@code version_bearing_display}: the first candidate naming a known
     * family with a version.
     */
    static String versionBearingDisplay(List<String> candidates) {
        for (String c : candidates) {
            String name = knownFamilyModelName(c);
            if (name != null && name.chars().anyMatch(ch -> asciiDigit((char) ch))) {
                return name;
            }
        }
        return null;
    }

    static String lowerRoot(String s) {
        return s.toLowerCase(Locale.ROOT);
    }
}
