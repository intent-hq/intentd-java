package dev.intentapp.intentd.service;

import java.security.SecureRandom;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.Locale;

public final class Ids {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final DateTimeFormatter SECONDS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss").withZone(ZoneOffset.UTC);

    private Ids() {}

    static String random(String prefix, int bytes) {
        byte[] buf = new byte[bytes];
        RANDOM.nextBytes(buf);
        return prefix + HexFormat.of().formatHex(buf);
    }

    /**
     * intentd's {@code now_iso}: RFC 3339 in UTC as the {@code time} crate
     * writes it, the fraction with its trailing zeros removed and left out when
     * zero ({@code 2026-12-03T08:15:06.01896Z}).
     */
    public static String now() {
        return iso(Instant.now());
    }

    static String iso(Instant t) {
        var out = new StringBuilder(SECONDS.format(t));
        int nanos = t.getNano();
        if (nanos != 0) {
            String digits = String.format(Locale.ROOT, "%09d", nanos);
            int end = digits.length();
            while (digits.charAt(end - 1) == '0') {
                end--;
            }
            out.append('.').append(digits, 0, end);
        }
        return out.append('Z').toString();
    }

    static String slug(String title) {
        String slug = title.toLowerCase(Locale.ROOT)
                           .replaceAll("[^a-z0-9]+", "-")
                           .replaceAll("^-+|-+$", "");
        if (slug.length() > 40) {
            slug = slug.substring(0, 40).replaceAll("-+$", "");
        }
        return slug.isEmpty() ? "workspace" : slug;
    }
}
