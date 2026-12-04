package dev.intentapp.intentd.service;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Message metadata fields only the daemon may set (intentd intent-core
 * daemon_only_metadata.rs, PROTOCOL §5.5 sender attribution, §5.17 lineage
 * sender; intentd#4037, #4047). A caller cannot name another workspace or
 * the Assistant as the sender: only a send the daemon composes
 * ({@link #composed}) keeps {@code fromWorkspaceId}, {@code senderVerified}
 * and a {@code lineage_message} / {@code chief_message} type.
 */
final class DaemonOnlyMetadata {
    private DaemonOnlyMetadata() {}

    static final String FROM_WORKSPACE_ID = "fromWorkspaceId";

    /**
     * {@code SENDER_VERIFIED_KEY}: the daemon's mark that it composed the
     * message; no stored history can vouch for it.
     */
    static final String SENDER_VERIFIED = "senderVerified";

    /** {@code COMPOSED_SENDER_TYPES}. */
    static final List<String> COMPOSED_SENDER_TYPES = List.of("lineage_message", "chief_message");

    /** Every daemon-only key a caller-supplied (live) metadata object loses. */
    static final List<String> CALLER_KEYS = List.of("fromPrincipalId", "humanAuthor", "submissionIds", "recoverySources", "fromAgentId", "fromAgentName",
            FROM_WORKSPACE_ID, SENDER_VERIFIED);

    private static final ThreadLocal<Boolean> COMPOSED = ThreadLocal.withInitial(() -> false);

    /**
     * {@code with_composed_sender}: runs a send whose sender the daemon
     * composed (and checked), so it is not re-attributed.
     */
    static <T> T composed(Supplier<T> send) {
        boolean was = COMPOSED.get();
        COMPOSED.set(true);
        try {
            return send.get();
        } finally {
            COMPOSED.set(was);
        }
    }

    static boolean inComposedSend() {
        return COMPOSED.get();
    }

    static boolean hasComposedSenderType(Map<?, ?> obj) {
        return obj.get("type") instanceof String t && COMPOSED_SENDER_TYPES.contains(t);
    }

    /**
     * {@code drop_composed_sender}: the composed-sender keys go, and a
     * composed {@code type} becomes {@code replacement} (or is removed).
     */
    @SuppressWarnings("unchecked")
    static void dropComposedSender(Map<?, ?> obj, String replacement) {
        obj.remove(FROM_WORKSPACE_ID);
        obj.remove(SENDER_VERIFIED);
        if (hasComposedSenderType(obj)) {
            if (replacement != null) {
                ((Map<Object, Object>) obj).put("type", replacement);
            } else {
                obj.remove("type");
            }
        }
    }

    /**
     * {@code strip(…, MetadataSource::Caller)}: every daemon-only key and a
     * composed type.
     */
    static void stripCaller(Map<?, ?> obj) {
        for (String k : CALLER_KEYS) {
            obj.remove(k);
        }
        dropComposedSender(obj, null);
    }

    /**
     * {@code strip(…, MetadataSource::History)}: stored history keeps who sent
     * each message but not the mark that this daemon composed it.
     */
    static void stripHistory(Map<?, ?> obj) {
        obj.remove(SENDER_VERIFIED);
    }
}
