package dev.intentapp.intentd.service;

import java.security.SecureRandom;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.Locale;

final class Ids {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private Ids() {}

    static String random(String prefix, int bytes) {
        byte[] buf = new byte[bytes];
        RANDOM.nextBytes(buf);
        return prefix + HexFormat.of().formatHex(buf);
    }

    static String now() {
        return TIMESTAMP.format(Instant.now());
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
