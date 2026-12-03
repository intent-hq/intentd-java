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
     * RFC 3339 in UTC with a fixed 9-digit fraction ({@code
     * 2026-12-03T08:15:06.018960000Z}). intentd's {@code now_iso} trims the
     * fraction's trailing zeros, so its strings do not sort in time order
     * ({@code :06.5Z} sorts before {@code :06Z}); the fixed width makes text
     * order equal time order for every {@code ORDER BY} and paging cursor.
     */
    public static String now() {
        return iso(Instant.now());
    }

    public static String iso(Instant t) {
        return SECONDS.format(t) + String.format(Locale.ROOT, ".%09dZ", t.getNano());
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
