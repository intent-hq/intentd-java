package dev.intentapp.intentd.service;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.service.E2bClient.Listed;
import dev.intentapp.intentd.service.E2bClient.Output;
import dev.intentapp.intentd.service.E2bClient.Sandbox;

/**
 * intent-nodes' {@code CloudProvider}: the calls the backend makes on one cloud
 * machine entry's provider. Errors are {@code cloud-machine-unavailable} /
 * {@code cloud-quota} RpcExceptions naming the entry; a machine the provider no
 * longer has is {@link E2bClient.Lost}.
 */
interface CloudApi {
    /** {@code CloudMachine.provider}. */
    String kind();

    /** A new machine of {@code image} (size {@code size}) with {@code tags}. */
    Sandbox create(String image, String size, int timeoutSecs,
                   Map<String, String> tags, String idempotencyKey);

    /** Run {@code cmd} in the machine and collect its output. */
    Output run(Sandbox machine, String cmd, List<String> args,
               Map<String, String> envs, Duration timeout);

    /**
     * Pause (keep memory, or stop to a disk snapshot); false when it was
     * already paused.
     */
    boolean pause(String id);

    /** Resume a paused machine (true) or keep a running one alive. */
    boolean connect(String id, int timeoutSecs);

    /** Keep the machine's session ahead of now by {@code timeoutSecs}. */
    void setTimeout(String id, int timeoutSecs);

    /** Delete the machine; false when it was already gone. */
    boolean delete(String id);

    /** The running and paused machines whose tags have every pair. */
    List<Listed> list(Map<String, String> tags);

    /**
     * Whether a resume keeps memory and processes (E2B), or starts a new
     * session from the disk.
     */
    /**
     * Whether the provider pauses a machine itself once {@link #setTimeout}
     * stops being renewed (E2B's lease).
     */
    default boolean hasLease() {
        return true;
    }

    /**
     * Whether the provider stops a machine that ran too long without a pause
     * (E2B), so the backend pauses it before that.
     */
    default boolean capsRun() {
        return hasLease();
    }

    default boolean keepsMemory() {
        return true;
    }

    /**
     * {@code entry_sandboxes_left}: whether the provider still lists a machine
     * of this backend started with entry {@code id}; true when it cannot
     * answer.
     */
    default boolean sandboxesLeft(String backendId, String id) {
        try {
            return list(Map.of("intentBackendId", backendId))
                    .stream()
                    .anyMatch(sb -> sb.metadata().get("intentEntryId") instanceof String e ? e.equals(id) : id.equals(CloudMachines.LEGACY_ENTRY));
        } catch (RuntimeException e) {
            return true;
        }
    }
}
