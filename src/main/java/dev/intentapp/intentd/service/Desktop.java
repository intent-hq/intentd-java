package dev.intentapp.intentd.service;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Desktop control (§5.51, {@code intent-core/src/desktop.rs}, {@code
 * intent-services/src/desktop.rs}).
 */
final class Desktop {
    private Desktop() {}

    /** A {@code desktop-target-mismatch} failure. */
    static final String TARGET_MISMATCH = "desktop-target-mismatch";

    /** Documented {@code desktop-target-mismatch} reasons. */
    static final List<String> TARGET_REASONS = List.of("window_unavailable", "not_frontmost", "outside_window", "obscured", "not_focused");

    /**
     * {@code DesktopError}: a stable protocol code, a detail and, once
     * established, the execution outcome.
     */
    static final class Failure extends RuntimeException {
        final String code;
        final String detail;
        String execution;
        String reason;

        Failure(String code, String detail) {
            super(code + ": " + detail, null, false, false);
            this.code = code;
            this.detail = detail;
        }

        /**
         * A client error's {@code data} read as a {@code DesktopError}
         * ({@code deny_unknown_fields}), sanitized; null when it is not one.
         */
        static Failure fromData(Object data) {
            if (!(data instanceof Map<?, ?> m)
                    || !Set.of("code", "detail", "execution", "reason").containsAll(m.keySet())
                    || !(m.get("code") instanceof String code)
                    || !(m.get("detail") instanceof String detail)) {
                return null;
            }
            Object execution = m.get("execution");
            Object reason = m.get("reason");
            if (execution != null && !(execution instanceof String)
                    || reason != null && !(reason instanceof String)) {
                return null;
            }
            var f = new Failure(code, detail);
            f.execution = (String) execution;
            f.reason = TARGET_MISMATCH.equals(code) && TARGET_REASONS.contains(reason)
                    ? (String) reason
                    : null;
            return f;
        }

        /** {@code numeric_code}. */
        int numericCode() {
            return switch (code) {
                case "forbidden" -> -32003;
                case "invalid-params", "not-found", "desktop-not-active", "desktop-stale-request", "desktop-stale-command", "desktop-stale-layout", "desktop-display-selection-required", "desktop-display-unavailable", TARGET_MISMATCH, "desktop-command-expired" ->
                        -32602;
                default -> -32603;
            };
        }

        /** The serialized {@code DesktopError}. */
        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("code", code);
            m.put("detail", detail);
            if (execution != null) {
                m.put("execution", execution);
            }
            if (reason != null) {
                m.put("reason", reason);
            }
            return m;
        }

        /** {@code Display}: {@code code: detail (execution: x, reason: y)}. */
        String text() {
            String s = code + ": " + detail;
            if (execution != null && reason != null) {
                return s + " (execution: " + execution + ", reason: " + reason + ")";
            }
            if (execution != null) {
                return s + " (execution: " + execution + ")";
            }
            if (reason != null) {
                return s + " (reason: " + reason + ")";
            }
            return s;
        }
    }
}
