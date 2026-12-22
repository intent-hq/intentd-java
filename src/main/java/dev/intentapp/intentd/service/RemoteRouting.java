package dev.intentapp.intentd.service;

import java.util.List;

/**
 * Where a remote agent's {@code workspace_api} frames run (intent-core
 * {@code remote_launch::workspace_api}; workspace-routing.md "Remote agents on
 * the executor link"). Calls on the agent's own checkout and host run on the
 * machine, a fixed set of control-plane namespaces and single methods is
 * forwarded to the backend as one {@code workspace.call} link request, and
 * everything else is refused. Both sides use this table: the backend never
 * trusts the machine's routing.
 */
final class RemoteRouting {
    private RemoteRouting() {}

    /**
     * The link request method that carries one forwarded frame: params {@code {
     * method, args }}.
     */
    static final String CALL_METHOD = "workspace.call";

    static final String COMMIT_POLICY_METHOD = "git.commitPolicy";
    static final String ATTACHMENTS_METHOD = "turn.attachments";
    static final String PLACEMENT_HELP_METHOD = "agent.placementHelp";
    static final String ATTACHMENT_DATA_METHOD = "file.attachmentData";
    static final String PULL_DATA_METHOD = "file.pullData";
    static final String MCP_PROXY_LIST_TOOLS_METHOD = "mcp.proxy.listTools";
    static final String MCP_PROXY_CALL_TOOL_METHOD = "mcp.proxy.callTool";
    static final String RETRY_SETUP_METHOD = "workspace.retrySetup";
    static final String GIT_ROOTS_METHOD = "git.listRoots";

    /**
     * The machine's own frames: they ride {@link #CALL_METHOD} but agent code
     * cannot send them.
     */
    static final List<String> INTERNAL_METHODS = List.of(
            COMMIT_POLICY_METHOD,
            ATTACHMENTS_METHOD,
            PLACEMENT_HELP_METHOD,
            ATTACHMENT_DATA_METHOD,
            PULL_DATA_METHOD,
            MCP_PROXY_LIST_TOOLS_METHOD,
            MCP_PROXY_CALL_TOOL_METHOD);

    static final List<String> FORWARDED_NAMESPACES = List.of(
            "note",
            "task",
            "agent",
            "pr",
            "mr",
            "comment",
            "event",
            "script",
            "primitive",
            "discussion",
            "crossWorkspace",
            "hook",
            "browser",
            "desktop",
            "mcp",
            "rpc");

    static final List<String> LOCAL_METHODS = List.of(
            "file.read",
            "file.write",
            "file.list",
            "file.delete",
            "file.mkdir",
            "file.rename",
            "file.getAttachment",
            "file.publish",
            "file.pull",
            "git.commit",
            "host.exec",
            "workspace.info");

    static final List<String> FORWARDED_METHODS = List.of(
            "workspace.details",
            "workspace.setTitle",
            "workspace.setStatusMessage",
            "workspace.setStatusImage",
            "workspace.setAgentName",
            "workspace.getPrimaryClient",
            "workspace.setPrimaryClient",
            "workspace.proposeSibling",
            "workspace.applyProposal",
            "workspace.archive",
            "workspace.unarchive",
            RETRY_SETUP_METHOD,
            "workspace.context",
            "workspace.referenceDocs",
            "workspace.timeline",
            "workspace.emitNotification",
            GIT_ROOTS_METHOD,
            "terminal.list",
            "terminal.readOutput",
            "search.workspace",
            "app.question.ask",
            "app.question.list",
            "app.question.dismiss",
            "secret.request",
            "secret.list",
            "secret.forget");

    static final String UNSUPPORTED_CODE = "remote-agent-unsupported";

    static final String GIT_ROOTS_MESSAGE = "remote-agent-unsupported: secondary git roots are registered on the backend; ws.git.listRoots lists this agent's submodules at their paths on its machine, so work in them by path (for example git -C <path> through ws.host.exec), not by gitRootId.";

    private static final String APP_MESSAGE = "remote-agent-unsupported: ws.app.* is for the Assistant workspace, whose agents run on the backend.";

    /** Node-link protocols (node-link.md "Version range"). */
    static final int SCRIPT_PROTOCOL = 8;

    static final int MCP_PROXY_PROTOCOL = 11;
    static final int SECRETS_PROTOCOL = 14;
    static final int SETUP_RETRY_PROTOCOL = 22;
    static final int SCRIPT_SECRETS_PROTOCOL = 30;

    enum Route {
        LOCAL,
        FORWARD,
        UNSUPPORTED
    }

    static Route route(String method) {
        if (INTERNAL_METHODS.contains(method)) {
            return Route.UNSUPPORTED;
        }
        if (method.startsWith("help.") || LOCAL_METHODS.contains(method)) {
            return Route.LOCAL;
        }
        if (FORWARDED_METHODS.contains(method)) {
            return Route.FORWARD;
        }
        int dot = method.indexOf('.');
        if (dot > 0 && dot < method.length() - 1 && FORWARDED_NAMESPACES.contains(method.substring(0, dot))) {
            return Route.FORWARD;
        }
        return Route.UNSUPPORTED;
    }

    /** The lowest negotiated protocol on which {@code method} is forwarded. */
    static int forwardMinProtocol(String method) {
        if (method.startsWith("script.")) {
            return SCRIPT_PROTOCOL;
        }
        if (method.equals(MCP_PROXY_LIST_TOOLS_METHOD) || method.equals(MCP_PROXY_CALL_TOOL_METHOD)) {
            return MCP_PROXY_PROTOCOL;
        }
        if (method.startsWith("secret.")) {
            return SECRETS_PROTOCOL;
        }
        if (method.equals(RETRY_SETUP_METHOD)) {
            return SETUP_RETRY_PROTOCOL;
        }
        return Executor.PROTOCOL_MIN;
    }

    /**
     * The error a forwarded {@code method} fails with on a link older than its
     * {@link #forwardMinProtocol}.
     */
    static String forwardRefusal(String method) {
        int min = forwardMinProtocol(method);
        String feature;
        if (method.startsWith("secret.")) {
            feature = "agent secrets on the machine";
        } else if (method.equals(RETRY_SETUP_METHOD)) {
            feature = "the setup retry";
        } else if (min == MCP_PROXY_PROTOCOL) {
            feature = "MCP server proxies";
        } else if (min == SCRIPT_PROTOCOL) {
            feature = "saved-script support";
        } else {
            feature = "a newer node link";
        }
        return UNSUPPORTED_CODE
                + ": `"
                + method
                + "` needs "
                + feature
                + " on both this machine and the backend (node-link protocol "
                + min
                + "); update Intent on both";
    }

    /** The error a refused frame fails with. */
    static String unsupportedMessage(String method) {
        int dot = method.indexOf('.');
        String namespace = dot < 0 ? method : method.substring(0, dot);
        if (namespace.equals("app")) {
            return APP_MESSAGE;
        }
        if (method.equals("git.registerRoot") || method.equals("git.unregisterRoot")) {
            return GIT_ROOTS_MESSAGE;
        }
        return UNSUPPORTED_CODE
                + ": `"
                + method
                + "` is not supported on remote agents yet (ws."
                + namespace
                + ".* is not available on an execution node). Remote agents can use ws.file, ws.git.commit, ws.host.exec and ws.workspace.info on their own checkout, and ws."
                + String.join(", ws.",
                        FORWARDED_NAMESPACES.stream()
                                            .filter(n -> !n.equals("mr"))
                                            .toList())
                + ", ws.app.question.ask, ws.secret (node-link protocol 14), ws.git.listRoots, ws.terminal.list and readOutput, ws.search, and the other ws.workspace calls (details, the setters, proposeSibling, applyProposal, archive, unarchive, retrySetup) through head.";
    }
}
