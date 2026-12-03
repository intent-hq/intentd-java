package dev.intentapp.intentd.rpc;

import java.util.function.Supplier;

/**
 * The principal a request runs for (intentd {@code current_caller}): every
 * wire connection is bound to the primary principal (the legacy token, UDS
 * and insecure mode all resolve to it). Bound only while a handler runs;
 * threads the handler starts do not inherit it, as a {@code tokio::spawn}
 * does not inherit intentd's task-local caller.
 */
public final class Caller {
    private Caller() {}

    private static final ScopedValue<String> PRINCIPAL = ScopedValue.newInstance();

    /** The bound principal id, or null outside a wire request. */
    public static String principalId() {
        return PRINCIPAL.isBound() ? PRINCIPAL.get() : null;
    }

    /** Runs {@code body} with {@code principalId} bound (null: unbound). */
    public static <T> T with(String principalId, Supplier<T> body) {
        if (principalId == null) {
            return body.get();
        }
        return ScopedValue.where(PRINCIPAL, principalId).call(body::get);
    }
}
