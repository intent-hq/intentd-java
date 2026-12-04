package dev.intentapp.intentd.service;

import java.util.LinkedHashMap;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * The daemon's run mode, fixed at start (nodes.md "Orchestrator mode"): the
 * persisted {@code daemon.mode} applies at the next start. An orchestrator
 * never starts a provider process itself; every agent runs on an exposed
 * machine, and local work is refused with {@code -32003} {@code
 * orchestrator-mode} before any write. Node mode is not ported.
 */
public final class DaemonMode {
    private static volatile boolean orchestrator;

    private DaemonMode() {}

    /** Startup wiring from {@code Main}: the effective {@code daemon.mode}. */
    public static void init(Object mode) {
        orchestrator = "orchestrator".equals(mode);
    }

    /** {@code orchestrator_mode}: the mode this process started in. */
    static boolean orchestrator() {
        return orchestrator;
    }

    /**
     * {@code may_spawn_provider_locally}: the one gate of every local provider
     * spawn.
     */
    static boolean maySpawnProviderLocally() {
        return !orchestrator;
    }

    /** {@code Error::OrchestratorMode(detail)}. */
    static RpcException refusal(String detail) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "orchestrator-mode");
        data.put("detail", detail);
        return new RpcException(-32003, "Not available on an orchestrator: " + detail, data);
    }

    /** {@code refuse_in_orchestrator_mode(what)}. */
    static void refuse(String what) {
        if (orchestrator) {
            throw refusal(what + " is off: this backend runs agents only on other machines");
        }
    }

    /**
     * {@code Error::OrchestratorLocalFolder}: a local folder source of
     * workspace.create.
     */
    static RpcException localFolder() {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "orchestrator-mode");
        return new RpcException(-32003, "New workspaces on an orchestrator use a GitHub or GitLab repository", data);
    }
}
