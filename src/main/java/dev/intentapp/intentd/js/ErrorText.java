package dev.intentapp.intentd.js;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

import dev.intentapp.intentd.config.Toml;

/**
 * Renders the shim's error text into rquickjs' display: {@code \u0001<hex>\u0001}
 * is an f64 shown with Rust's {@code {:?}}, {@code \u0002} a heap pointer
 * ({@code {:?}} of a raw pointer: process-specific), and
 * {@code \u0003<len>:<bytes>} a string shown with Rust's {@code {:?}}.
 */
final class ErrorText {
    private ErrorText() {}

    static String render(String text) {
        if (text.indexOf('\u0001') < 0 && text.indexOf('\u0002') < 0 && text.indexOf('\u0003') < 0) {
            return text;
        }
        byte[] b = text.getBytes(StandardCharsets.UTF_8);
        var out = new StringBuilder();
        int i = 0;
        int plainStart = 0;
        while (i < b.length) {
            byte c = b[i];
            if (c == 1) {
                out.append(new String(b, plainStart, i - plainStart, StandardCharsets.UTF_8));
                int end = i + 1;
                while (end < b.length && b[end] != 1) {
                    end++;
                }
                long bits = Long.parseUnsignedLong(new String(b, i + 1, end - i - 1, StandardCharsets.US_ASCII),
                        16);
                out.append(rustDebugF64(Double.longBitsToDouble(bits)));
                i = end + 1;
                plainStart = i;
            } else if (c == 2) {
                out.append(new String(b, plainStart, i - plainStart, StandardCharsets.UTF_8));
                out.append("0x0");
                i++;
                plainStart = i;
            } else if (c == 3) {
                out.append(new String(b, plainStart, i - plainStart, StandardCharsets.UTF_8));
                int colon = i + 1;
                while (b[colon] != ':') {
                    colon++;
                }
                int len = Integer.parseInt(new String(b, i + 1, colon - i - 1, StandardCharsets.US_ASCII));
                String s = new String(b, colon + 1, len, StandardCharsets.UTF_8);
                out.append(Toml.rustDebug(s));
                i = colon + 1 + len;
                plainStart = i;
            } else {
                i++;
            }
        }
        out.append(new String(b, plainStart, b.length - plainStart, StandardCharsets.UTF_8));
        return out.toString();
    }

    /** Rust's {@code {:?}} for f64. */
    static String rustDebugF64(double d) {
        if (Double.isNaN(d)) {
            return "NaN";
        }
        if (Double.isInfinite(d)) {
            return d > 0 ? "inf" : "-inf";
        }
        String s = Toml.rustDisplay(d);
        double a = Math.abs(d);
        if (a != 0 && (a >= 1e16 || a < 1e-4)) {
            // Debug switches to exponent form outside [1e-4, 1e16).
            String e = shortestExp(d);
            return e;
        }
        return s.contains(".") ? s : s + ".0";
    }

    private static String shortestExp(double d) {
        // Shortest round-trip digits, Rust style: 1e16, 1.5e-5.
        BigDecimal bd = new BigDecimal(Double.toString(d)).stripTrailingZeros();
        String unscaled = bd.unscaledValue()
                            .abs()
                            .toString();
        int exp = unscaled.length() - 1 - bd.scale();
        String mant = unscaled.length() == 1 ? unscaled : unscaled.charAt(0) + "." + unscaled.substring(1);
        return (d < 0 ? "-" : "")
                + mant
                + "e"
                + exp;
    }
}
