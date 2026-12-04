package dev.intentapp.intentd.service;

import java.text.Normalizer;
import java.text.Normalizer.Form;
import java.util.ArrayList;

/** RFC 3492 Punycode decoding, used to check {@code xn--} labels. */
final class Punycode {
    private static final int BASE = 36;
    private static final int TMIN = 1;
    private static final int TMAX = 26;
    private static final int SKEW = 38;
    private static final int DAMP = 700;
    private static final int INITIAL_BIAS = 72;
    private static final int INITIAL_N = 128;

    private Punycode() {}

    private static int adapt(int delta, int numPoints, boolean first) {
        delta = first ? delta / DAMP : delta / 2;
        delta += delta / numPoints;
        int k = 0;
        while (delta > ((BASE - TMIN) * TMAX) / 2) {
            delta /= BASE - TMIN;
            k += BASE;
        }
        return k + (BASE - TMIN + 1) * delta / (delta + SKEW);
    }

    private static int digit(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0' + 26;
        }
        if (c >= 'a' && c <= 'z') {
            return c - 'a';
        }
        if (c >= 'A' && c <= 'Z') {
            return c - 'A';
        }
        return -1;
    }

    /** The decoded label, or null when {@code input} is not valid Punycode. */
    static String decode(String input) {
        var out = new StringBuilder();
        int basic = input.lastIndexOf('-');
        if (basic > 0) {
            for (int j = 0; j < basic; j++) {
                char c = input.charAt(j);
                if (c >= 0x80) {
                    return null;
                }
                out.append(c);
            }
        }
        int[] cps = out.codePoints().toArray();
        var points = new ArrayList<Integer>();
        for (int cp : cps) {
            points.add(cp);
        }
        long n = INITIAL_N;
        long i = 0;
        int bias = INITIAL_BIAS;
        int in = basic > 0 ? basic + 1 : 0;
        while (in < input.length()) {
            long oldi = i;
            long w = 1;
            for (int k = BASE; ; k += BASE) {
                if (in >= input.length()) {
                    return null;
                }
                int d = digit(input.charAt(in++));
                if (d < 0) {
                    return null;
                }
                i += d * w;
                if (i > Integer.MAX_VALUE) {
                    return null;
                }
                int t = k <= bias
                        ? TMIN
                        : k >= bias + TMAX ? TMAX : k - bias;
                if (d < t) {
                    break;
                }
                w *= BASE - t;
                if (w > Integer.MAX_VALUE) {
                    return null;
                }
            }
            int size = points.size() + 1;
            bias = adapt((int) (i - oldi), size, oldi == 0);
            n += i / size;
            if (n > 0x10FFFF || (n >= 0xD800 && n <= 0xDFFF)) {
                return null;
            }
            i %= size;
            points.add((int) i, (int) n);
            i++;
        }
        var sb = new StringBuilder();
        for (int cp : points) {
            sb.appendCodePoint(cp);
        }
        return sb.toString();
    }

    /**
     * Whether an {@code xn--} label (without the prefix) is one the WHATWG
     * host parser accepts: decodable, not all ASCII, NFC, no leading
     * combining mark, and every code point valid as is under UTS #46 (an
     * approximation: no upper-case, compatibility, control, format,
     * unassigned, private or space code points).
     */
    static boolean decodes(String input) {
        String d = decode(input);
        if (d == null || d.isEmpty() || d.chars().allMatch(c -> c < 0x80)) {
            return false;
        }
        if (!Normalizer.isNormalized(d, Form.NFC)) {
            return false;
        }
        int first = d.codePointAt(0);
        int ft = Character.getType(first);
        if (ft == Character.NON_SPACING_MARK || ft == Character.ENCLOSING_MARK || ft == Character.COMBINING_SPACING_MARK) {
            return false;
        }
        return d.codePoints().allMatch(cp -> {
            int t = Character.getType(cp);
            if (t == Character.CONTROL
                    || t == Character.FORMAT
                    || t == Character.UNASSIGNED
                    || t == Character.PRIVATE_USE
                    || t == Character.SURROGATE
                    || t == Character.SPACE_SEPARATOR
                    || t == Character.LINE_SEPARATOR
                    || t == Character.PARAGRAPH_SEPARATOR) {
                return false;
            }
            if (Character.toLowerCase(cp) != cp || Character.isUpperCase(cp) || Character.isTitleCase(cp)) {
                return false;
            }
            String one = new String(Character.toChars(cp));
            return Normalizer.normalize(one, Form.NFKC).equals(one);
        });
    }
}
