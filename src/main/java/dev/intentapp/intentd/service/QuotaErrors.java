package dev.intentapp.intentd.service;

import java.util.List;
import java.util.Locale;

/**
 * Provider usage/quota rejections (intentd intent-acp error.rs {@code
 * message_is_quota_exceeded}, agent_manager.rs {@code stamp_quota_failure}):
 * a turn failed because the account's allowance is spent (HTTP 429, an
 * upstream {@code rate_limit_error}, an exhausted plan), not because the
 * request was wrong. Classified on the rendered text (message and bounded
 * {@code data}, where provider bridges nest the upstream body); a local
 * disk-quota failure never counts.
 */
final class QuotaErrors {
    private QuotaErrors() {}

    /** The {@code errorCode} stamped on {@code agent:failed}. */
    static final String QUOTA_EXCEEDED_ERROR_CODE = "quota-exceeded";

    /** {@code QUOTA_MESSAGE_MARKERS}, lower case. */
    static final List<String> QUOTA_MESSAGE_MARKERS = List.of(
            "429",
            "too many requests",
            "rate_limit_error",
            "insufficient_quota",
            "rate limit",
            "quota",
            "usage limit",
            "\"errorkind\":\"rate_limit\"",
            "\"errorkind\": \"rate_limit\"",
            "\"errorkind\":\"billing_error\"",
            "\"errorkind\": \"billing_error\"",
            "usagelimitexceeded",
            "ratelimitexceeded",
            "limit · resets",
            "weekly limit",
            "spend limit",
            "5-hour limit",
            "opus limit",
            "is out of usage ·",
            "out of usage credits",
            "out of extra usage",
            "doesn't include usage credits",
            "doesn't include extra usage",
            "usage allocation has been disabled");

    /** {@code LOCAL_RESOURCE_QUOTA_MARKERS}: the denylist checked first. */
    static final List<String> LOCAL_RESOURCE_QUOTA_MARKERS = List.of("disk quota", "edquot", "quota exceeded while writing");

    /**
     * {@code message_is_quota_exceeded}: ASCII-lowercased (as Rust's {@code
     * to_ascii_lowercase}), the denylist wins.
     */
    static boolean messageIsQuotaExceeded(String message) {
        if (message == null) {
            return false;
        }
        var b = new StringBuilder(message.length());
        message.chars().forEach(c -> b.append(c >= 'A' && c <= 'Z'
                ? (char) (c + 32)
                : (char) c));
        String msg = b.toString();
        for (String m : LOCAL_RESOURCE_QUOTA_MARKERS) {
            if (msg.contains(m)) {
                return false;
            }
        }
        for (String m : QUOTA_MESSAGE_MARKERS) {
            if (msg.contains(m.toLowerCase(Locale.ROOT))) {
                return true;
            }
        }
        return false;
    }
}
