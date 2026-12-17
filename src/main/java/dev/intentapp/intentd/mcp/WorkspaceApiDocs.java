package dev.intentapp.intentd.mcp;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;

import dev.intentapp.intentd.json.Json;

/**
 * The {@code workspace_api} tool's documentation (intent-acp {@code
 * mcp_server::tools}, {@code compact_reference}, {@code workspace_api_docs}):
 * the full description pruned by agent features, its compact and condensed
 * forms, {@code ws.help} output, specialist model options, remote placement
 * help, the plain-folder rewrite, and the harness 3.10 compact reference.
 * The text constants are extracted verbatim from the Rust sources into
 * {@code workspace-api-docs.json} (scripts/rsconst2.py).
 */
public final class WorkspaceApiDocs {
    private WorkspaceApiDocs() {}

    private static final Map<String, Object> C = load();

    @SuppressWarnings("unchecked")
    private static Map<String, Object> load() {
        try (InputStream in = WorkspaceApiDocs.class.getResourceAsStream("/dev/intentapp/intentd/mcp/workspace-api-docs.json")) {
            return (Map<String, Object>) Json.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException | NullPointerException e) {
            throw new IllegalStateException("missing workspace-api-docs.json", e);
        }
    }

    static String s(String key) {
        return (String) C.get(key);
    }

    /** A {@code ws.browser.docs} topic ({@code browser_docs/<topic>.md}), or null. */
    public static String browserDoc(String topic) {
        if (!List.of("overview", "capture", "examples").contains(topic)) {
            return null;
        }
        try (var in = WorkspaceApiDocs.class.getResourceAsStream("browser_docs/" + topic + ".md")) {
            return in == null ? null : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @SuppressWarnings("unchecked")
    static List<Object> l(String key) {
        return (List<Object>) C.get(key);
    }

    /** {@code AgentFeaturesSettings}. */
    public record Features(
            boolean backgroundHooks,
            boolean hostExec,
            boolean scripts,
            boolean terminalAccess,
            boolean browserAutomation,
            boolean desktopControl,
            boolean richChatBlocks,
            boolean structuredQuestions,
            boolean secretRequests,
            boolean attentionRequests,
            boolean stateSnapshot,
            boolean prMonitor,
            boolean taskGraph,
            boolean peerAgents,
            boolean mcpTools) {

        /** From {@code agentFeatures.*} values (absent = the default, true). */
        public static Features of(Function<String, Object> get) {
            Predicate<String> f = k -> !Boolean.FALSE.equals(get.apply(k));
            return new Features(
                    f.test("backgroundHooks"),
                    f.test("hostExec"),
                    f.test("scripts"),
                    f.test("terminalAccess"),
                    f.test("browserAutomation"),
                    f.test("desktopControl"),
                    f.test("richChatBlocks"),
                    f.test("structuredQuestions"),
                    f.test("secretRequests"),
                    f.test("attentionRequests"),
                    f.test("stateSnapshot"),
                    f.test("prMonitor"),
                    f.test("taskGraph"),
                    f.test("peerAgents"),
                    f.test("mcpTools"));
        }

        /** Every feature by name, as {@code agentFeatures} carries them. */
        public Map<String, Object> toMap() {
            var out = new LinkedHashMap<String, Object>();
            out.put("backgroundHooks", backgroundHooks);
            out.put("hostExec", hostExec);
            out.put("scripts", scripts);
            out.put("terminalAccess", terminalAccess);
            out.put("browserAutomation", browserAutomation);
            out.put("desktopControl", desktopControl);
            out.put("richChatBlocks", richChatBlocks);
            out.put("structuredQuestions", structuredQuestions);
            out.put("secretRequests", secretRequests);
            out.put("attentionRequests", attentionRequests);
            out.put("stateSnapshot", stateSnapshot);
            out.put("prMonitor", prMonitor);
            out.put("taskGraph", taskGraph);
            out.put("peerAgents", peerAgents);
            out.put("mcpTools", mcpTools);
            return out;
        }

        Features withSecretRequests(boolean v) {
            return new Features(
                    backgroundHooks,
                    hostExec,
                    scripts,
                    terminalAccess,
                    browserAutomation,
                    desktopControl,
                    richChatBlocks,
                    structuredQuestions,
                    v,
                    attentionRequests,
                    stateSnapshot,
                    prMonitor,
                    taskGraph,
                    peerAgents,
                    mcpTools);
        }

        /**
         * {@code hook_agent_features}: a hook run never requests secrets or
         * drives the desktop.
         */
        public Features forHook() {
            return new Features(
                    backgroundHooks,
                    hostExec,
                    scripts,
                    terminalAccess,
                    browserAutomation,
                    false,
                    richChatBlocks,
                    structuredQuestions,
                    false,
                    attentionRequests,
                    stateSnapshot,
                    prMonitor,
                    taskGraph,
                    peerAgents,
                    mcpTools);
        }

        Features withStructuredQuestions(boolean v) {
            return new Features(
                    backgroundHooks,
                    hostExec,
                    scripts,
                    terminalAccess,
                    browserAutomation,
                    desktopControl,
                    richChatBlocks,
                    v,
                    secretRequests,
                    attentionRequests,
                    stateSnapshot,
                    prMonitor,
                    taskGraph,
                    peerAgents,
                    mcpTools);
        }
    }

    /** {@code effective_agent_features}. */
    public static Features effective(Features configured, boolean isSubAgent, boolean isChief) {
        Features f = configured;
        if (isSubAgent) {
            f = f.withStructuredQuestions(false).withSecretRequests(false);
        }
        if (!f.hostExec() || isChief) {
            f = f.withSecretRequests(false);
        }
        return f;
    }

    /** {@code SpecialistModelOption(s)}. */
    public record ModelOption(String provider, String model, String hint,
            String reasoningEffort) {}

    public record ModelOptions(String specialist, String defaultModel, List<ModelOption> options) {}

    /** {@code WorkspaceApiDocsInputs}. */
    public record Inputs(
            boolean isChief,
            Features features,
            List<ModelOptions> modelOptions,
            boolean isSubAgent,
            boolean plainFolder,
            String remotePlacementHelp,
            boolean truncatingProvider,
            List<String> capabilityMethods) {}

    // ---- text helpers (Rust semantics) ---------------------------------------------------------

    /** {@code str::lines}. */
    static List<String> lines(String s) {
        var out = new ArrayList<String>();
        int start = 0;
        while (start < s.length()) {
            int nl = s.indexOf('\n', start);
            String line = nl < 0 ? s.substring(start) : s.substring(start, nl);
            if (line.endsWith("\r")) {
                line = line.substring(0, line.length() - 1);
            }
            out.add(line);
            if (nl < 0) {
                break;
            }
            start = nl + 1;
        }
        return out;
    }

    static boolean rustWs(int c) {
        return c == ' '
                || (c >= 0x09 && c <= 0x0D)
                || c == 0x85
                || c == 0xA0
                || c == 0x1680
                || (c >= 0x2000 && c <= 0x200A)
                || c == 0x2028
                || c == 0x2029
                || c == 0x202F
                || c == 0x205F
                || c == 0x3000;
    }

    static String trimStart(String s) {
        int i = 0;
        while (i < s.length() && rustWs(s.codePointAt(i))) {
            i += Character.charCount(s.codePointAt(i));
        }
        return s.substring(i);
    }

    static String trim(String s) {
        String t = trimStart(s);
        int end = t.length();
        while (end > 0) {
            int cp = t.codePointBefore(end);
            if (!rustWs(cp)) {
                break;
            }
            end -= Character.charCount(cp);
        }
        return t.substring(0, end);
    }

    /** Byte length of the leading whitespace (ASCII in these docs). */
    static int indent(String line, String trimmed) {
        return line.getBytes(StandardCharsets.UTF_8).length - trimmed.getBytes(StandardCharsets.UTF_8).length;
    }

    static String replacen(String s, String from, String to) {
        int i = s.indexOf(from);
        return i < 0 ? s : s.substring(0, i) + to + s.substring(i + from.length());
    }

    // ---- gating --------------------------------------------------------------------------------

    /** {@code gated_prefixes}: (prefix, feature setting). */
    static List<String[]> gatedPrefixes(Features f) {
        var out = new ArrayList<String[]>();
        if (!f.backgroundHooks()) {
            out.add(new String[] {"ws.hook.", "agentFeatures.backgroundHooks"});
        }
        if (!f.hostExec()) {
            out.add(new String[] {"ws.host.", "agentFeatures.hostExec"});
        }
        if (!f.scripts()) {
            out.add(new String[] {"ws.script.", "agentFeatures.scripts"});
        }
        if (!f.terminalAccess()) {
            out.add(new String[] {"ws.terminal.", "agentFeatures.terminalAccess"});
        }
        if (!f.desktopControl()) {
            out.add(new String[] {"ws.desktop.", "agentFeatures.desktopControl"});
        }
        if (!f.browserAutomation()) {
            out.add(new String[] {"ws.browser.", "agentFeatures.browserAutomation"});
        }
        if (!f.structuredQuestions()) {
            out.add(new String[] {"ws.app.question.", "agentFeatures.structuredQuestions"});
        }
        if (!f.secretRequests() || !f.hostExec()) {
            out.add(new String[] {"ws.secret.", "agentFeatures.secretRequests"});
        }
        if (!f.attentionRequests()) {
            out.add(new String[] {"ws.agent.requestDiscussion", "agentFeatures.attentionRequests"});
            out.add(new String[] {"ws.agent.reportBlocker", "agentFeatures.attentionRequests"});
            out.add(new String[] {"ws.agent.resolveBlocker", "agentFeatures.attentionRequests"});
        }
        if (!f.prMonitor()) {
            for (String m : List.of("ws.pr.monitors", "ws.pr.monitor", "ws.pr.unmonitor",
                    "ws.mr.monitors", "ws.mr.monitor", "ws.mr.unmonitor")) {
                out.add(new String[] {m, "agentFeatures.prMonitor"});
            }
        }
        if (!f.peerAgents()) {
            out.add(new String[] {"ws.agent.retire", "agentFeatures.peerAgents"});
        }
        if (!f.mcpTools()) {
            out.add(new String[] {"ws.mcp.", "agentFeatures.mcpTools"});
        }
        return out;
    }

    /** {@code denied_feature}: the setting that disables a frame method, or null. */
    public static String deniedFeature(Features f, String method) {
        if (method.equals("desktop.endControl")) {
            return null;
        }
        for (String[] g : gatedPrefixes(f)) {
            String ns = g[0].startsWith("ws.") ? g[0].substring(3) : g[0];
            boolean hit = ns.endsWith(".") ? method.startsWith(ns) : method.equals(ns);
            if (hit) {
                return g[1];
            }
        }
        return null;
    }

    /**
     * {@code prune_doc_lines}: drop gated {@code ws.*} entries with their
     * continuation lines.
     */
    static String pruneDocLines(String base, Predicate<String> gated) {
        var kept = new ArrayList<String>();
        boolean skipping = false;
        for (String line : lines(base)) {
            String trimmed = trimStart(line);
            int indent = indent(line, trimmed);
            if (indent == 2 && trimmed.startsWith("ws.")) {
                skipping = gated.test(trimmed);
            } else if (indent < 4 || trimmed.isEmpty()) {
                skipping = false;
            }
            if (!skipping) {
                kept.add(line);
            }
        }
        var out = new StringBuilder(base.length());
        boolean prevBlank = false;
        for (String line : kept) {
            if (line.isEmpty() && prevBlank) {
                continue;
            }
            prevBlank = line.isEmpty();
            out.append(line).append('\n');
        }
        if (!base.endsWith("\n") && out.length() > 0) {
            out.setLength(out.length() - 1);
        }
        return out.toString();
    }

    private static boolean docLineMatchesGate(String line, String gate) {
        if (gate.endsWith(".")) {
            return line.startsWith(gate);
        }
        return line.startsWith(gate)
                && line.length() > gate.length()
                && (line.charAt(gate.length()) == '(' || line.charAt(gate.length()) == ' ');
    }

    /** {@code workspace_api_description}. */
    public static String description(boolean isChief, Features f) {
        String base = isChief ? s("tools.WORKSPACE_API_DESCRIPTION_CHIEF") : s("tools.WORKSPACE_API_DESCRIPTION");
        var gated = gatedPrefixes(f);
        if (gated.isEmpty() && f.taskGraph()) {
            return base;
        }
        String out = pruneDocLines(base,
                line -> gated.stream().anyMatch(g -> docLineMatchesGate(line, g[0])));
        if (!f.attentionRequests()) {
            out = replacen(out, s("tools.REPORT_TO_PARENT_ATTENTION_XREF"), "");
        }
        if (!f.hostExec()) {
            out = replacen(out, s("tools.HOOK_HOST_EXEC_INDEX_XREF"), "");
            out = replacen(out, s("tools.HOOK_HOST_EXEC_DOC_XREF"), "");
        }
        if (!f.backgroundHooks()) {
            out = replacen(out, s("tools.SCRIPT_COMPLETION_HOOK_LINE"), "");
        }
        if (!f.prMonitor()) {
            out = replacen(out, s("tools.PR_MONITOR_INDEX_XREF"), "");
            out = replacen(out, s("tools.PR_MONITOR_INDEX_SNAPSHOT_LABEL"), s("tools.PR_MONITOR_INDEX_SNAPSHOT_LABEL_OFF"));
            out = replacen(out, s("tools.PR_MONITOR_HOOK_XREF"), "");
            out = replacen(out, s("tools.PR_MONITOR_SNAPSHOT_XREF_LINE"), "");
            out = replacen(out, s("tools.PR_MONITOR_ONLY_METHODS"), s("tools.PR_MONITOR_ONLY_METHODS_OFF"));
        }
        if (!f.taskGraph()) {
            out = replacen(out, s("tools.TASK_GRAPH_DELEGATE_PARAMS"), s("tools.TASK_GRAPH_DELEGATE_PARAMS_OFF"));
            out = replacen(out, s("tools.TASK_GRAPH_UNBLOCKED_WAKE_XREF"), "");
            out = replacen(out, s("tools.TASK_GRAPH_BATCH_FORM_LINE"), "");
            out = replacen(out, s("tools.TASK_GRAPH_SETCONTENT_XREF"), "");
            out = replacen(out, s("tools.TASK_GRAPH_CONVERT_BLOCKS_GRAMMAR"), s("tools.TASK_GRAPH_CONVERT_BLOCKS_GRAMMAR_OFF"));
        }
        return out;
    }

    // ---- plain folders, bridge, assistant ------------------------------------------------------

    /** {@code plain_folder_refusal}. */
    public static String plainFolderRefusal(String method) {
        String binding = "ws." + method;
        for (Object p : l("tools.PLAIN_FOLDER_PREFIXES")) {
            String prefix = (String) p;
            if (prefix.endsWith(".") ? binding.startsWith(prefix) : binding.equals(prefix)) {
                return binding + " is not available in plain-folder workspaces";
            }
        }
        return null;
    }

    /** {@code plain_folder_description}. */
    public static String plainFolderDescription(String desc) {
        String out = pruneDocLines(desc,
                line -> l("tools.PLAIN_FOLDER_PREFIXES")
                        .stream()
                        .anyMatch(p -> line.startsWith((String) p)));
        for (Object pair : l("tools.PLAIN_FOLDER_XREF_REWRITES")) {
            var p = (List<?>) pair;
            out = out.replace((String) p.get(0), (String) p.get(1));
        }
        return out;
    }

    /** {@code rpc::documents_replaced_binding}. */
    static boolean documentsReplacedBinding(String line) {
        String t = trimStart(line);
        if (!t.startsWith("ws.")) {
            return false;
        }
        String rest = t.substring(3);
        if (rest.startsWith("crossWorkspace.")) {
            return true;
        }
        for (Object pair : l("bindings/rpc.REPLACED_BY_RPC")) {
            String path = (String) ((List<?>) pair).get(0);
            if (rest.startsWith(path) && rest.substring(path.length()).startsWith("(")) {
                return true;
            }
        }
        return false;
    }

    /** {@code workspace_api_description_for_bridge}. */
    public static String descriptionForBridge(boolean isChief, Features f, boolean isSubAgent) {
        String base = description(isChief, f);
        if (!isSubAgent) {
            if (!isChief) {
                return base;
            }
            String out = pruneDocLines(base, WorkspaceApiDocs::documentsReplacedBinding);
            for (Object pair : l("tools.ASSISTANT_RPC_XREF_REWRITES")) {
                var p = (List<?>) pair;
                out = out.replace((String) p.get(0), (String) p.get(1));
            }
            return out;
        }
        var kept = new ArrayList<String>();
        for (String line : lines(base)) {
            String t = trimStart(line);
            if (!t.startsWith("ws.workspace.proposeSibling(") && !t.startsWith("ws.workspace.applyProposal(") && !t.startsWith("ws.rpc.")) {
                kept.add(line);
            }
        }
        return String.join("\n", kept);
    }

    /** {@code compact_workspace_api_description}. */
    public static String compactDescription(boolean isChief, Features f) {
        String full = description(isChief, f);
        String header = s("tools.NAMESPACE_INDEX_HEADER");
        int start = full.indexOf(header);
        if (start < 0) {
            return full;
        }
        int rel = full.substring(start).indexOf("\n\n");
        int indexEnd = rel < 0 ? full.length() : start + rel;
        return full.substring(0, start)
                + s("tools.NAMESPACE_INDEX_HEADER_COMPACT")
                + full.substring(start + header.length(), indexEnd)
                + "\n";
    }

    /** {@code condensed_workspace_api_description}. */
    public static String condensedDescription(boolean isChief, Features f, List<ModelOptions> modelOptions) {
        String full = description(isChief, f);
        var out = new StringBuilder(full.length() / 2);
        boolean inApi = false;
        for (String line : lines(full)) {
            if (inApi && line.startsWith("Examples")) {
                inApi = false;
            }
            if (!inApi) {
                out.append(line).append('\n');
                if (line.equals("API:")) {
                    inApi = true;
                }
                continue;
            }
            String trimmed = trimStart(line);
            if (indent(line, trimmed) >= 4 && !trimmed.isEmpty()) {
                continue;
            }
            String c = condensedMethodLine(line);
            if (c != null) {
                out.append(c).append('\n');
            }
        }
        String injected = injectModelOptions(out.toString(), modelOptions);
        return injected != null ? injected : out.toString();
    }

    /**
     * {@code condensed_method_line}: the signature and the comment's first
     * sentence.
     */
    static String condensedMethodLine(String line) {
        int sep = line.indexOf("  // ");
        if (sep < 0) {
            return line;
        }
        int commentStart = sep + 5;
        String comment = line.substring(commentStart);
        if (comment.startsWith(s("tools.ALIAS_SUMMARY_PREFIX"))) {
            return null;
        }
        Integer end = firstSentenceEnd(comment);
        if (end != null && end < comment.length()) {
            comment = comment.substring(0, end);
        }
        String signature = collapseNestedReturnShape(line.substring(0, sep));
        if (signature == null && commentStart + comment.length() == line.length()) {
            return line;
        }
        return (signature == null ? line.substring(0, sep) : signature)
                + "  // "
                + comment;
    }

    /** {@code collapse_nested_return_shape}; null when nothing collapses. */
    static String collapseNestedReturnShape(String signature) {
        String arrow = " → ";
        int a = signature.indexOf(arrow);
        if (a < 0) {
            return null;
        }
        String head = signature.substring(0, a + arrow.length());
        String shape = signature.substring(a + arrow.length());
        int depth = 0;
        boolean collapsed = false;
        var out = new StringBuilder(signature.length()).append(head);
        int i = 0;
        while (i < shape.length()) {
            int ch = shape.codePointAt(i);
            i += Character.charCount(ch);
            if (ch == '{') {
                depth++;
                if (depth == 2) {
                    out.append("{…}");
                    collapsed = true;
                }
            } else if (ch == '}') {
                depth = Math.max(0, depth - 1);
            }
            if (depth < 2 && !(ch == '}' && depth == 1)) {
                out.appendCodePoint(ch);
            }
        }
        return collapsed ? out.toString() : null;
    }

    /**
     * {@code first_sentence_end}: the byte-free char index just past the first
     * ". ".
     */
    static Integer firstSentenceEnd(String comment) {
        int from = 0;
        while (true) {
            int idx = comment.indexOf(". ", from);
            if (idx < 0) {
                return null;
            }
            from = idx + 1;
            if (idx > 0 && comment.charAt(idx - 1) == '.') {
                continue;
            }
            String before = comment.substring(0, idx);
            int ws = Math.max(before.lastIndexOf(' '), before.lastIndexOf('('));
            String word = before.substring(ws + 1);
            boolean abbrev = false;
            for (Object a : l("tools.MID_SENTENCE_ABBREVIATIONS")) {
                if (word.equalsIgnoreCase((String) a) && asciiOnly(word)) {
                    abbrev = true;
                }
            }
            if (abbrev) {
                continue;
            }
            return idx + 1;
        }
    }

    private static boolean asciiOnly(String s) {
        return s.chars().allMatch(c -> c < 128);
    }

    // ---- help ----------------------------------------------------------------------------------

    /** {@code help_index}. */
    public static String helpIndex(boolean isChief, Features f) {
        var block = new ArrayList<String>();
        boolean started = false;
        for (String l : lines(description(isChief, f))) {
            if (!started && !l.startsWith("Namespaces")) {
                continue;
            }
            started = true;
            if (trim(l).isEmpty()) {
                break;
            }
            block.add(l);
        }
        return String.join("\n", block) + "\n\nCall ws.help(\"<namespace>\") for one namespace's full signatures.";
    }

    /** A {@code help_namespace} refusal. */
    public static final class HelpError extends Exception {
        public HelpError(String m) {
            super(m, null, false, false);
        }
    }

    public static final String SUB_AGENT_QUESTION_DENIED = s("dispatch.SUB_AGENT_QUESTION_DENIED");
    public static final String SUB_AGENT_SECRET_DENIED = s("dispatch.SUB_AGENT_SECRET_DENIED");

    /** {@code help_namespace}. */
    public static String helpNamespace(boolean isChief, Features f, boolean isSubAgent,
            String namespace)
            throws HelpError {
        String ns = trim(namespace);
        while (ns.startsWith("ws.")) {
            ns = ns.substring(3);
        }
        while (ns.endsWith("*")) {
            ns = ns.substring(0, ns.length() - 1);
        }
        while (ns.endsWith(".")) {
            ns = ns.substring(0, ns.length() - 1);
        }
        String desc = descriptionForBridge(isChief, f, isSubAgent);
        if (!ns.isEmpty()) {
            String dotPrefix = "ws." + ns + ".";
            String callPrefix = "ws." + ns + "(";
            var out = new ArrayList<String>();
            boolean inSegment = false;
            boolean api = false;
            for (String line : lines(desc)) {
                if (!api && !line.startsWith("API:")) {
                    continue;
                }
                api = true;
                String trimmed = trimStart(line);
                int indent = indent(line, trimmed);
                if (indent == 2 && trimmed.startsWith("ws.")) {
                    inSegment = trimmed.startsWith(dotPrefix) || trimmed.startsWith(callPrefix);
                } else if (indent < 4 || trimmed.isEmpty()) {
                    inSegment = false;
                }
                if (inSegment) {
                    out.add(line);
                }
            }
            if (!out.isEmpty()) {
                return String.join("\n", out);
            }
            String gate = "ws." + ns + ".";
            for (String[] g : gatedPrefixes(f)) {
                if (gate.startsWith(g[0]) || g[0].startsWith(gate)) {
                    if (isSubAgent && g[0].equals("ws.app.question.")) {
                        throw new HelpError("namespace `" + ns + "` — " + SUB_AGENT_QUESTION_DENIED);
                    }
                    if (isSubAgent && g[0].equals("ws.secret.")) {
                        throw new HelpError("namespace `" + ns + "` — " + SUB_AGENT_SECRET_DENIED);
                    }
                    throw new HelpError("namespace `" + ns + "` is disabled in settings (" + g[1] + " = false)");
                }
            }
        }
        var available = new ArrayList<String>();
        boolean started = false;
        boolean skippedHeader = false;
        for (String l : lines(desc)) {
            if (!started && !l.startsWith("Namespaces")) {
                continue;
            }
            started = true;
            if (!skippedHeader) {
                skippedHeader = true;
                continue;
            }
            if (trim(l).isEmpty()) {
                break;
            }
            String t = trimStart(l);
            if (!t.startsWith("ws.")) {
                continue;
            }
            String rest = t.substring(3);
            int star = rest.indexOf(".*");
            if (star >= 0) {
                available.add(rest.substring(0, star));
            } else {
                for (String name : List.of("help", "search")) {
                    if (rest.startsWith(name + "(")) {
                        available.add(name);
                        break;
                    }
                }
            }
        }
        throw new HelpError("unknown namespace `" + namespace + "` — available: " + String.join(", ", available));
    }

    // ---- model options and placement help ------------------------------------------------------

    /** {@code workspace_api_description_with_model_options}. */
    public static String descriptionWithModelOptions(boolean isChief, Features f, List<ModelOptions> options,
            boolean isSubAgent) {
        String base = descriptionForBridge(isChief, f, isSubAgent);
        if (options.isEmpty()) {
            return base;
        }
        String out = injectModelOptions(base, options);
        return out != null ? out : base;
    }

    static String injectModelOptions(String base, List<ModelOptions> options) {
        if (options.isEmpty()) {
            return null;
        }
        return injectBlock(base, "ws.agent.delegate(", modelOptionsBlock(options));
    }

    /**
     * Insert {@code block} after the entry starting with {@code anchor} (its
     * continuation lines).
     */
    private static String injectBlock(String base, String anchor, String block) {
        var out = new StringBuilder(base.length() + block.length());
        boolean inEntry = false;
        boolean inserted = false;
        for (String line : lines(base)) {
            String trimmed = trimStart(line);
            int indent = indent(line, trimmed);
            boolean continuation = indent >= 4 && !trimmed.isEmpty();
            if (inEntry && !continuation && !inserted) {
                out.append(block);
                inserted = true;
            }
            if (indent == 2 && trimmed.startsWith("ws.")) {
                inEntry = trimmed.startsWith(anchor);
            }
            out.append(line).append('\n');
        }
        if (inEntry && !inserted) {
            out.append(block);
            inserted = true;
        }
        if (!inserted) {
            return null;
        }
        if (!base.endsWith("\n") && out.length() > 0) {
            out.setLength(out.length() - 1);
        }
        return out.toString();
    }

    /** {@code inject_remote_placement_help}. */
    public static String injectRemotePlacementHelp(String base, String help) {
        var block = new StringBuilder();
        for (String line : lines(help)) {
            block.append("    ")
                 .append(trim(line))
                 .append('\n');
        }
        String withCreate = injectBlock(base, "ws.agent.create(", block.toString());
        if (withCreate == null) {
            return base;
        }
        String pointer = "    " + trim(s("tools.DELEGATE_PLACEMENT_POINTER")) + "\n";
        String withDelegate = injectBlock(withCreate, "ws.agent.delegate(", pointer);
        return withDelegate != null ? withDelegate : withCreate;
    }

    private static String flat(String s) {
        return s.replace('\n', ' ').replace('\r', ' ');
    }

    /** {@code model_options_block}. */
    public static String modelOptionsBlock(List<ModelOptions> options) {
        var block = new StringBuilder("    Specialist model options (for `ws.agent.delegate`/`ws.agent.create` "
                + "pass the BARE model id as `model` — compound `provider:model` ids are "
                + "rejected; an option shown as `model` on <provider> also takes that "
                + "provider as the `provider` param; omit `model` to use the "
                + "specialist's default; on `ws.agent.delegate` an option's `effort` is "
                + "applied automatically unless you pass an explicit `reasoningEffort` — "
                + "`ws.agent.create` applies only the `reasoningEffort` you pass):\n");
        for (ModelOptions spec : options) {
            block.append("      ")
                 .append(flat(spec.specialist()))
                 .append(": ");
            var entries = new ArrayList<String>();
            entries.add(spec.defaultModel() != null ? "default `" + flat(spec.defaultModel()) + "`" : "default: provider default");
            for (ModelOption o : spec.options()) {
                var e = new StringBuilder("`" + flat(o.model()) + "`");
                if (!o.provider().isEmpty()) {
                    e.append(" on ").append(flat(o.provider()));
                }
                var paren = new ArrayList<String>();
                if (!o.hint().isEmpty()) {
                    paren.add(flat(o.hint()));
                }
                if (!o.reasoningEffort().isEmpty()) {
                    paren.add("effort: " + flat(o.reasoningEffort()));
                }
                if (!paren.isEmpty()) {
                    e.append(" (")
                     .append(String.join("; ", paren))
                     .append(")");
                }
                entries.add(e.toString());
            }
            block.append(String.join(", ", entries)).append('\n');
        }
        return block.toString();
    }

    // ---- V1 docs (harness 1.0 - 3.9) -----------------------------------------------------------

    private static String shape(Inputs in, String description) {
        String d = in.remotePlacementHelp() != null && !in.plainFolder()
                ? injectRemotePlacementHelp(description, in.remotePlacementHelp())
                : description;
        return in.plainFolder() ? plainFolderDescription(d) : d;
    }

    public static String v1Full(Inputs in) {
        return shape(
                in,
                descriptionWithModelOptions(in.isChief(), in.features(), in.modelOptions(),
                        in.isSubAgent()));
    }

    public static String v1Condensed(Inputs in) {
        return shape(in,
                condensedDescription(in.isChief(), in.features(), in.modelOptions()));
    }

    public static String v1ToolDescription(Inputs in) {
        if (in.truncatingProvider()) {
            String compact = compactDescription(in.isChief(), in.features());
            return in.plainFolder() ? plainFolderDescription(compact) : compact;
        }
        return v1Full(in);
    }

    public static String v1PromptReference(Inputs in) {
        return in.truncatingProvider() ? v1Condensed(in) : null;
    }

    public static String v1PromptSection(String reference) {
        return s("tools.WORKSPACE_API_SYSTEM_PROMPT_HEADING") + "\n\nThe `workspace_api` (ws.*) API reference: every method's signature with " + "a one-line summary. The MCP tool description you see is a compact index of the " + "same surface; call ws.help(\"<namespace>\") for one namespace's full docs.\n\n" + reference;
    }

    // ---- V3.10 compact reference ---------------------------------------------------------------

    public static String v310ToolDescription(Inputs in) {
        return CompactReference.toolDescription(in);
    }

    public static String v310PromptReference(Inputs in) {
        return CompactReference.promptReference(in);
    }

    public static String v310PromptSection(String reference) {
        return s("tools.WORKSPACE_API_SYSTEM_PROMPT_HEADING") + "\n\nThe `workspace_api` tool runs JavaScript against " + "this reference.\n\n" + reference;
    }

    public static String v310Help(String text) {
        return CompactReference.help(text);
    }
}
