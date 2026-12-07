package dev.intentapp.intentd.mcp;

import java.util.ArrayList;
import java.util.List;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;

/**
 * intent-acp's {@code bindings} preludes: the JavaScript that defines
 * {@code ws.*} as thin {@code host({ method, args })} wrappers, assembled per
 * agent features, sub-agent status and chief workspace, then the suggestion
 * guard. The fragments are the Rust constants, verbatim.
 */
public final class Preludes {
    private Preludes() {}

    static String p(String file, String name) {
        return WorkspaceApiDocs.s("bindings/" + file + "." + name);
    }

    static String agent(Features f) {
        String js = p("agent", "PRELUDE");
        if (f.attentionRequests() && f.peerAgents()) {
            return js;
        }
        if (!f.attentionRequests()) {
            js = WorkspaceApiDocs.replacen(js, p("agent", "ATTENTION_PRELUDE_SEGMENT"), "");
        }
        if (!f.peerAgents()) {
            js = WorkspaceApiDocs.replacen(js, p("agent", "RETIRE_PRELUDE_SEGMENT"), "");
        }
        return js;
    }

    static String pr(Features f) {
        return f.prMonitor() ? p("pr", "PRELUDE") + p("pr", "MONITOR_PRELUDE_SEGMENT") : p("pr", "PRELUDE");
    }

    static String workspace(boolean isSubAgent) {
        String js = p("workspace", "PRELUDE");
        if (isSubAgent) {
            js = WorkspaceApiDocs.replacen(js, p("workspace", "PROPOSE_SIBLING_PRELUDE"), "");
            js = WorkspaceApiDocs.replacen(js, p("workspace", "APPLY_PROPOSAL_PRELUDE"), "");
        }
        return js;
    }

    static String app(Features f) {
        var fragments = new ArrayList<String>(List.of(p("app/workspaces", "PRELUDE"), p("app/agents", "PRELUDE"), p("app/proposal", "PRELUDE")));
        if (f.structuredQuestions()) {
            fragments.add(p("app/question", "PRELUDE"));
            fragments.add("if (ws.app && ws.app.question) { ws.app.question.list = () => __call('app.question.list', {}); ws.app.question.dismiss = () => __call('app.question.dismiss', {}); }");
        }
        fragments.addAll(List.of(p("app/settings", "PRELUDE"), p("app/specialists", "PRELUDE"), p("app/ui", "PRELUDE")));
        return String.join("\n", fragments);
    }

    /** {@code namespaces_prelude}. */
    static String namespaces(Features features, boolean isSubAgent) {
        Features f = features;
        if ((isSubAgent && (f.structuredQuestions() || f.secretRequests()))
                || (f.secretRequests() && !f.hostExec())) {
            f = f.withStructuredQuestions(f.structuredQuestions() && !isSubAgent).withSecretRequests(f.secretRequests() && f.hostExec() && !isSubAgent);
        }
        var fragments = new ArrayList<String>(
                List.of(
                        p("help", "PRELUDE"),
                        workspace(isSubAgent),
                        p("note", "PRELUDE"),
                        p("task", "PRELUDE"),
                        p("comment", "PRELUDE"),
                        p("discussion", "PRELUDE"),
                        p("primitive", "PRELUDE"),
                        p("cross_workspace", "PRELUDE"),
                        p("search", "PRELUDE"),
                        pr(f)));
        if (f.desktopControl()) {
            fragments.add(p("desktop", "PRELUDE"));
        }
        if (f.browserAutomation()) {
            fragments.add(p("browser", "PRELUDE"));
        }
        fragments.addAll(List.of(agent(f), p("event", "PRELUDE"), p("git", "PRELUDE")));
        if (f.hostExec()) {
            fragments.add(p("host", "PRELUDE"));
        }
        if (f.secretRequests()) {
            fragments.add(p("secret", "PRELUDE"));
        }
        if (f.backgroundHooks()) {
            fragments.add(p("hook", "PRELUDE"));
        }
        if (f.scripts()) {
            fragments.add(p("script", "PRELUDE"));
        }
        if (f.terminalAccess()) {
            fragments.add(p("terminal", "PRELUDE"));
        }
        if (f.mcpTools()) {
            fragments.add(p("mcp", "PRELUDE"));
        }
        fragments.add(p("file", "PRELUDE"));
        fragments.add("if (ws.file) { ws.file.publish = (pathOrOpts, opts) => { const args = typeof pathOrOpts === 'string' ? Object.assign({}, opts || {}, { path: pathOrOpts }) : (pathOrOpts || {}); return __call('file.publish', args); }; }");
        fragments.add(p("app_library", "PRELUDE"));
        fragments.add(app(f));
        return String.join("\n", fragments) + "\n";
    }

    /** {@code rpc::replaced_prelude}. */
    static String replacedPrelude() {
        var js = new StringBuilder("\n    globalThis.ws = globalThis.ws || {};\n    ws.crossWorkspace = {};\n");
        for (Object o : WorkspaceApiDocs.l("bindings/rpc.REPLACED_BY_RPC")) {
            var pair = (List<?>) o;
            String path = (String) pair.get(0);
            int dot = path.lastIndexOf('.');
            String ns = dot < 0 ? "" : path.substring(0, dot);
            String name = dot < 0 ? path : path.substring(dot + 1);
            String message = "ws." + path + " is retired for the Assistant: use " + pair.get(1);
            js.append("    if (ws.")
              .append(ns)
              .append(") ws.")
              .append(ns)
              .append('.')
              .append(name)
              .append(" = async () => { throw new Error(")
              .append(Json.write(message))
              .append("); };\n");
        }
        return js.toString();
    }

    /**
     * {@code assemble_prelude} (with {@code retire_replaced} for the agent
     * bridge): the namespaces, machine models, chief-only namespaces, then
     * the guard.
     */
    public static String forAgentBridge(Features features, boolean isSubAgent, boolean isChief,
            boolean machineModels) {
        Features f = isChief && features.secretRequests()
                ? features.withSecretRequests(false)
                : features;
        var prelude = new StringBuilder(namespaces(f, isSubAgent));
        if (machineModels) {
            prelude.append(p("agent", "MACHINE_MODELS_PRELUDE"));
        }
        if (isChief) {
            prelude.append(p("app/mcp", "PRELUDE"));
            prelude.append(p("app/chats", "PRELUDE"));
            if (!isSubAgent) {
                prelude.append(p("rpc", "PRELUDE"));
                prelude.append(replacedPrelude());
            }
        }
        prelude.append(Suggest.guardPrelude());
        return prelude.toString();
    }

    /** {@code workspace::RETRY_SETUP_PRELUDE}. */
    public static String retrySetupPrelude() {
        return p("workspace", "RETRY_SETUP_PRELUDE");
    }
}
