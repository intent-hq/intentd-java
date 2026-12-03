package dev.intentapp.intentd.service;

/**
 * intentd's {@code note_ops::strip_markdown_formatting}, used for task titles.
 */
final class MarkdownText {
    private MarkdownText() {}

    static String stripFormatting(String text) {
        if (text.isEmpty()) {
            return "";
        }
        String r = stripPaired(text, "**");
        r = stripPaired(r, "__");
        r = stripPaired(r, "~~");
        r = stripPaired(r, "`");
        r = stripLinks(r);
        r = stripLeadingHeaders(r);
        return SetContentRules.trimUnicode(r);
    }

    /**
     * {@code strip_paired}: {@code <d>x<d>} becomes {@code x} for a non-empty
     * {@code x}.
     */
    private static String stripPaired(String s, String delim) {
        var out = new StringBuilder();
        String rest = s;
        while (true) {
            int open = rest.indexOf(delim);
            if (open < 0) {
                out.append(rest);
                return out.toString();
            }
            String after = rest.substring(open + delim.length());
            int close = after.indexOf(delim);
            if (close > 0) {
                out.append(rest, 0, open).append(after, 0, close);
                rest = after.substring(close + delim.length());
            } else {
                out.append(rest, 0, open + delim.length());
                rest = after;
            }
        }
    }

    /** {@code strip_links}: {@code [label](target)} becomes {@code label}. */
    private static String stripLinks(String s) {
        var out = new StringBuilder();
        String rest = s;
        int open;
        while ((open = rest.indexOf('[')) >= 0) {
            String after = rest.substring(open + 1);
            int close = after.indexOf(']');
            if (close >= 0) {
                String label = after.substring(0, close);
                String tail = after.substring(close + 1);
                if (!label.contains("[") && tail.startsWith("(")) {
                    int paren = tail.indexOf(')', 1);
                    if (paren >= 0) {
                        out.append(rest, 0, open).append(label);
                        rest = tail.substring(paren + 1);
                        continue;
                    }
                }
            }
            out.append(rest, 0, open + 1);
            rest = rest.substring(open + 1);
        }
        return out.append(rest).toString();
    }

    /**
     * {@code strip_leading_headers}: a 1-6 {@code #} prefix followed by
     * whitespace is dropped per line.
     */
    private static String stripLeadingHeaders(String s) {
        String[] lines = s.split("\n", -1);
        for (int i = 0; i < lines.length; i++) {
            String line = lines[i];
            int hashes = 0;
            while (hashes < line.length() && line.charAt(hashes) == '#') {
                hashes++;
            }
            if (hashes >= 1 && hashes <= 6) {
                String after = line.substring(hashes);
                int k = 0;
                while (k < after.length() && " \t\n\r\u000b\f".indexOf(after.charAt(k)) >= 0) {
                    k++;
                }
                if (k > 0) {
                    lines[i] = after.substring(k);
                }
            }
        }
        return String.join("\n", lines);
    }
}
