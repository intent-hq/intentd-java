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

    /**
     * {@code message_is_transient_upstream_disconnect}: a disconnect marker and
     * no terminal or quota marker.
     */
    static boolean messageIsTransientUpstreamDisconnect(String message) {
        if (message == null) {
            return false;
        }
        String msg = asciiLower(message);
        for (String m : TERMINAL_MESSAGE_MARKERS) {
            if (msg.contains(m)) {
                return false;
            }
        }
        if (messageIsQuotaExceeded(msg)) {
            return false;
        }
        for (String m : TRANSIENT_DISCONNECT_MARKERS) {
            if (msg.contains(m)) {
                return true;
            }
        }
        return false;
    }

    /** {@code TRANSIENT_DISCONNECT_MARKERS}. */
    static final List<String> TRANSIENT_DISCONNECT_MARKERS = List.of(
            "connection reset",
            "reset by peer",
            "econnreset",
            "connection aborted",
            "econnaborted",
            "broken pipe",
            "epipe",
            "unexpected eof",
            "unexpected end of file",
            "connection closed",
            "closed mid-response",
            "closed mid response",
            "stream closed",
            "stream ended",
            "without a stop reason",
            "without stop reason",
            "ended without stop");

    /**
     * {@code TERMINAL_MESSAGE_MARKERS}: the denylist of the transient
     * classifiers.
     */
    static final List<String> TERMINAL_MESSAGE_MARKERS = List.of(
            "http 4",
            "status 4",
            "status: 4",
            "status code 4",
            "\"status\":4",
            "\"status\": 4",
            "400 bad request",
            "401 unauthorized",
            "403 forbidden",
            "404 not found",
            "422 unprocessable",
            "429 too many requests",
            "bad request",
            "unauthorized",
            "forbidden",
            "too many requests",
            "invalid_request_error",
            "authentication_error",
            "permission_error",
            "not_found_error",
            "model not found",
            "invalid api key");

    /** {@code TRANSIENT_PROVIDER_FETCH_MARKERS}. */
    static final List<String> TRANSIENT_PROVIDER_FETCH_MARKERS = List.of(
            "\"apistatus\":\"unavailable\"",
            "\"apistatus\": \"unavailable\"",
            "apistatus: unavailable",
            "\"apistatus\":\"overloaded\"",
            "\"apistatus\": \"overloaded\"",
            "apistatus: overloaded",
            "fetch failed",
            "econnrefused",
            "etimedout",
            "socket hang up",
            "aborted due to timeout",
            "timeouterror",
            "\"details\":\"terminated\"",
            "\"details\": \"terminated\"",
            "typeerror: terminated");

    private static String asciiLower(String message) {
        var b = new StringBuilder(message.length());
        message.chars().forEach(c -> b.append(c >= 'A' && c <= 'Z'
                ? (char) (c + 32)
                : (char) c));
        return b.toString();
    }

    /**
     * {@code message_is_transient_provider_fetch_failure}: a transient fetch
     * or connection marker and no terminal or quota marker (the denylist wins).
     */
    static boolean messageIsTransientProviderFetchFailure(String message) {
        String msg = asciiLower(message);
        for (String m : TERMINAL_MESSAGE_MARKERS) {
            if (msg.contains(m)) {
                return false;
            }
        }
        if (messageIsQuotaExceeded(msg)) {
            return false;
        }
        for (String m : TRANSIENT_PROVIDER_FETCH_MARKERS) {
            if (msg.contains(m)) {
                return true;
            }
        }
        for (String m : TRANSIENT_DISCONNECT_MARKERS) {
            if (msg.contains(m)) {
                return true;
            }
        }
        return false;
    }

    /**
     * {@code is_transient_provider_fetch_failure}: an RPC error (not a
     * cancellation, not a closed stdout) whose text classifies as transient.
     */
    static boolean isTransientProviderFetchFailure(String kind, Long rpcCode, String rpcMessage,
            String text) {
        if (!"rpc".equals(kind) || rpcCode == null) {
            return false;
        }
        if (rpcCode == -32800 || (rpcCode == 0 && "agent stdout closed".equals(rpcMessage))) {
            return false;
        }
        return messageIsTransientProviderFetchFailure(text);
    }
}
