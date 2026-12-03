package dev.intentapp.intentd.json;

import java.nio.charset.StandardCharsets;

/**
 * Rust's {@code String::from_utf8_lossy}: every maximal invalid subsequence
 * becomes one U+FFFD (Java's own decoder groups them differently).
 */
public final class Utf8 {
    private Utf8() {}

    private static boolean cont(byte[] b, int i) {
        return i < b.length && (b[i] & 0xC0) == 0x80;
    }

    public static String lossy(byte[] b) {
        var out = new StringBuilder(b.length);
        int i = 0;
        while (i < b.length) {
            int start = i;
            int c = b[i++] & 0xFF;
            if (c < 0x80) {
                out.append((char) c);
                continue;
            }
            boolean ok;
            if (c >= 0xC2 && c <= 0xDF) {
                ok = cont(b, i);
                if (ok) {
                    i++;
                }
            } else if (c >= 0xE0 && c <= 0xEF) {
                int n = i < b.length ? b[i] & 0xFF : -1;
                ok = (c == 0xE0 && n >= 0xA0 && n <= 0xBF)
                     || (c >= 0xE1
                        && c <= 0xEC
                        && n >= 0x80
                        && n <= 0xBF)
                     || (c == 0xED && n >= 0x80 && n <= 0x9F)
                     || (c >= 0xEE && n >= 0x80 && n <= 0xBF);
                if (ok) {
                    i++;
                    ok = cont(b, i);
                    if (ok) {
                        i++;
                    }
                }
            } else if (c >= 0xF0 && c <= 0xF4) {
                int n = i < b.length ? b[i] & 0xFF : -1;
                ok = (c == 0xF0 && n >= 0x90 && n <= 0xBF)
                     || (c >= 0xF1
                        && c <= 0xF3
                        && n >= 0x80
                        && n <= 0xBF)
                     || (c == 0xF4 && n >= 0x80 && n <= 0x8F);
                if (ok) {
                    i++;
                    ok = cont(b, i);
                    if (ok) {
                        i++;
                        ok = cont(b, i);
                        if (ok) {
                            i++;
                        }
                    }
                }
            } else {
                ok = false;
            }
            if (ok) {
                out.append(new String(b, start, i - start, StandardCharsets.UTF_8));
            } else {
                out.append('�');
            }
        }
        return out.toString();
    }
}
