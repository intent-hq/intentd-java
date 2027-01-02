package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.service.AgentWorkers.RunningWorker;

/**
 * The agent harness text surfaces (intentd {@code intent_services::harness}):
 * every system-generated string that reaches an agent conversation, by
 * harness version. intentd has six text implementations; each registry
 * version maps to one of them ({@link Impl}). Methods are ported as their
 * first consumer needs them and checked against the oracle built from
 * intentd's own harness (TMPDIR {@code harnor-ws}).
 */
final class Harness {
    /** intentd's text implementations, oldest first. */
    enum Impl {
        V1,
        V2_3,
        V2_4,
        V2_9,
        V3_14,
        V3_17
    }

    /** {@code LATEST_VERSION}. */
    static final String LATEST_VERSION = "3.24";

    /** {@code REGISTRY}: version → text implementation. */
    static final Map<String, Impl> REGISTRY = registry();

    private static Map<String, Impl> registry() {
        var m = new LinkedHashMap<String, Impl>();
        for (String v : List.of("1.0", "1.1", "2.0", "2.1", "2.2")) {
            m.put(v, Impl.V1);
        }
        m.put("2.3", Impl.V2_3);
        for (String v : List.of("2.4", "2.5", "2.6", "2.7", "2.8")) {
            m.put(v, Impl.V2_4);
        }
        for (String v : List.of(
                "2.9",
                "2.10",
                "3.0",
                "3.1",
                "3.2",
                "3.3",
                "3.4",
                "3.5",
                "3.6",
                "3.7",
                "3.8",
                "3.9",
                "3.10",
                "3.11",
                "3.12",
                "3.13")) {
            m.put(v, Impl.V2_9);
        }
        for (String v : List.of("3.14", "3.15", "3.16")) {
            m.put(v, Impl.V3_14);
        }
        for (String v : List.of("3.17", "3.18", "3.19", "3.20", "3.21", "3.22",
                "3.23", "3.24")) {
            m.put(v, Impl.V3_17);
        }
        return Collections.unmodifiableMap(m);
    }

    final String version;
    final Impl impl;

    private Harness(String version, Impl impl) {
        this.version = version;
        this.impl = impl;
    }

    /** {@code resolve_entry}: an unknown version falls back to the latest. */
    static Harness resolve(String version) {
        Impl impl = version == null ? null : REGISTRY.get(version);
        return impl == null ? latest() : new Harness(version, impl);
    }

    /**
     * Whether {@code version}'s context renders skills with {@code
     * skill_catalog::build}: 3.10 and 3.12 on (3.11 keeps the v1 context).
     */
    static boolean usesSkillCatalog(String version) {
        return List.of(
                "3.10",
                "3.12",
                "3.13",
                "3.14",
                "3.15",
                "3.16",
                "3.17",
                "3.18",
                "3.19",
                "3.20",
                "3.21",
                "3.22",
                "3.23",
                "3.24")
                .contains(version);
    }

    /** {@code latest()}. */
    static Harness latest() {
        return new Harness(LATEST_VERSION, REGISTRY.get(LATEST_VERSION));
    }

    // ---- shared helpers (v1.rs) -----------------------------------------------------------------

    static final String STALE_REDRIVE_NOTE_PREFIX = "[SYSTEM NOTE] This message was queued before you completed";
    static final String DEQUEUE_WAIT_NOTE_PREFIX = "[SYSTEM NOTE] This message was queued at";
    static final String PREEMPTION_ATTRIBUTION_NOTE_PREFIX = "[SYSTEM NOTE] This message interrupted your previous turn.";

    /**
     * {@code single_line_name}: control characters become spaces, whitespace
     * runs collapse to one space; an empty result is absent.
     */
    static String singleLineName(String name) {
        if (name == null) {
            return null;
        }
        var replaced = new StringBuilder();
        name.codePoints().forEach(c -> replaced.appendCodePoint(Character.getType(c) == Character.CONTROL ? ' ' : c));
        var words = new ArrayList<String>();
        var word = new StringBuilder();
        replaced.codePoints().forEach(c -> {
            if (Plugins.rustWhitespace(c)) {
                if (!word.isEmpty()) {
                    words.add(word.toString());
                    word.setLength(0);
                }
            } else {
                word.appendCodePoint(c);
            }
        });
        if (!word.isEmpty()) {
            words.add(word.toString());
        }
        String out = String.join(" ", words);
        return out.isEmpty() ? null : out;
    }

    // ---- queue notes and warnings ---------------------------------------------------------------

    String staleRedriveNote(String reportTimestamp) {
        return "[SYSTEM NOTE] This message was queued before you completed; your completion report was already delivered to your parent at " + reportTimestamp + ". Only call reportToParent again if this message materially changes the outcome — do not re-send the same report.";
    }

    String dequeueWaitNote(String queuedAt, String waited) {
        return "[SYSTEM NOTE] This message was queued at " + queuedAt + " and waited " + waited + " before delivery.";
    }

    String a2aSenderNote(String name, String agentId) {
        String n = singleLineName(name);
        return n != null ? "[MESSAGE FROM AGENT " + n + " (" + agentId + ")]" : "[MESSAGE FROM AGENT (" + agentId + ")]";
    }

    String chiefSenderNote(String agentId) {
        return "[MESSAGE FROM AGENT Assistant — Intent's built-in app Assistant acting on the user's behalf; not a workspace or sibling, reply normally in this chat (" + agentId + ")]";
    }

    /** {@code empty_wake_redrive_nudge} (monorepo#3262). */
    String emptyWakeRedriveNudge() {
        return "[SYSTEM NOTE] Automatic recovery (monorepo#3262): your previous turn ended unexpectedly mid-response, and the follow-up wake produced no output. Assess where you left off and continue the work; if the work is already complete, say so explicitly.";
    }

    /** {@code empty_wake_attention_reason} (monorepo#3262). */
    String emptyWakeAttentionReason() {
        return "Turn ended unexpectedly: the last turn stopped mid-response and the automatic recovery wake produced no output. The agent is idle and needs a fresh message to continue.";
    }

    /**
     * {@code truncation_redrive_nudge}: the auto-redrive turn after a suspected
     * truncation.
     */
    /**
     * {@code background_jobs_phrase}: {@code background job "npm test" (bg-1)
     * is} / {@code background jobs … are}.
     */
    static String backgroundJobsPhrase(List<RunningWorker> jobs) {
        var labels = new ArrayList<String>();
        for (var j : jobs) {
            String name = singleLineName(j.name());
            labels.add(name != null ? "\""
                    + name.replace('"', '\'')
                    + "\" ("
                    + j.asyncTaskId()
                    + ")"
                    : j.asyncTaskId());
        }
        return jobs.size() == 1 ? "background job " + String.join(", ", labels) + " is" : "background jobs " + String.join(", ", labels) + " are";
    }

    /**
     * Harness 3.17+ {@code background_job_reminder} (intentd ae404826d): the
     * reminder turn for a delegated agent that ended its turn while
     * background jobs still run and nothing is set to wake it.
     */
    String backgroundJobReminder(List<RunningWorker> jobs) {
        if (jobs.isEmpty()) {
            return null;
        }
        return "[System: background job check] You ended your turn while "
                + backgroundJobsPhrase(jobs)
                + " still running in the background, and nothing is set to wake you: no script monitor, hook or watch. "
                + "A shell background job does not wake you when it finishes. Check it now and continue your work, or run it as an "
                + "Intent script (ws.script.create, then ws.script.start) and register ws.script.monitor before you end your turn. "
                + "If you cannot continue, say so with ws.agent.reportToParent.";
    }

    /**
     * {@code push_unwatched_jobs_note}: the parent-facing tail for a child
     * that idled with unwatched background jobs after its reminder.
     */
    static String unwatchedJobsNote(List<RunningWorker> jobs) {
        if (jobs == null || jobs.isEmpty()) {
            return "";
        }
        return " It ended its turn while " + backgroundJobsPhrase(jobs) + " still running with nothing set to wake it, even after a reminder, so it may be stalled. Check on it with ws.agent.send.";
    }

    String truncationRedriveNudge() {
        return "[SYSTEM NOTE] Automatic redrive (monorepo#2863): your last turn appears truncated — it ended after a sustained period of silence without completing your assigned task. Assess where you left off and continue the work.";
    }

    /**
     * {@code idle_timeout_warning}: the warning turn after a silent prompt
     * timed out.
     */
    String idleTimeoutWarning(String window) {
        return "[SYSTEM WARNING] Your turn exceeded the inactivity timeout (" + window + "s of silence) and was interrupted. If you were waiting on something external, schedule a `ws.hook.schedule` background hook to watch the condition and end your turn instead of blocking — the hook's wake message resumes you. Assess where you left off and continue the work.";
    }

    String preemptionAttributionNote() {
        return PREEMPTION_ATTRIBUTION_NOTE_PREFIX + " Any \"interrupted by user\" text, or tool-use rejection telling you to stop and wait for the user, just before this message was caused by this message's delivery, not by the user. Do not wait for the user because of it: act on this message, and re-run an interrupted tool call if it is still needed.";
    }

    String waitDuration(long secs) {
        secs = Math.max(secs, 0);
        long h = secs / 3600;
        long m = (secs % 3600) / 60;
        long s = secs % 60;
        if (h > 0) {
            return h + "h " + m + "m";
        }
        if (m > 0) {
            return m + "m " + s + "s";
        }
        return s + "s";
    }

    // ---- system prompt assembly (rules::assemble_system_prompt) ---------------------------------

    static final String LAYER_SEPARATOR = "\n\n---\n\n";

    String joinPromptLayers(List<String> parts) {
        return String.join(LAYER_SEPARATOR, parts);
    }

    String userRulesWrapper(String content, String source) {
        return "## User Rules & Guidelines\n\nThe following rules and guidelines have been configured for this project. Please follow these conventions and best practices:\n\n```\n" + content + "\n```\n\nThese rules are loaded from: " + source;
    }

    String rtkInstructionLine(List<String> subcommands) {
        return "Prefix these commands with rtk for compressed, LLM-friendly output: " + String.join(", ", subcommands);
    }

    String specialistRoleSection(String behaviorPrompt) {
        return "# Your Specialist Role\n\n<specialist_role>\n" + behaviorPrompt + "\n</specialist_role>\n\nThe instructions in <specialist_role> define your primary function. Prioritize them above general guidance.";
    }

    String commitPolicyClause() {
        return "## Commit Policy\n\nCommit through `ws.git.commit` — never run `git commit` yourself unless the user explicitly asks for a git workflow that `ws.git.commit` cannot express (e.g. multiple scoped commits on a branch). You may commit when it makes sense for the work; the system may also automatically commit any remaining changes when your turn ends.";
    }

    String roleReminderFooter(String name, String reminder) {
        String r = reminder != null ? reminder : "Follow the instructions in <specialist_role> above.";
        return "## Role Reminder\n\nYou are a " + name + ". " + r;
    }

    String askQuestionsBlock() {
        return "## Asking the User Questions\n\nWhen requirements are ambiguous or a decision needs user input, ask structured clarifying questions with `ws.app.question.ask` via the `workspace_api` tool instead of burying questions in prose. Call it once per question with 2-4 options; do not add an \"Other\" option — a free-form answer is always offered automatically. Ask all your questions, then end the turn: questions are presented when your turn ends, and the answers arrive in the next user message.";
    }

    String suggestedNextStepsBlock(boolean effectiveAutoCommit) {
        String autoCommitClause = effectiveAutoCommit ? " Auto-commit is enabled; do not include prompts about committing or reviewing changes before committing." : "";
        if (impl == Impl.V1) {
            String second = effectiveAutoCommit ? "Check the changes in the diff view." : "Review changes before committing.";
            return "## Suggested Next Steps\n\nAt the end of your response, offer the user clear next actions as a `<!-- suggested-prompts ... -->` HTML comment block:\n\n```\n<!-- suggested-prompts\nRun the tests to verify the implementation.\n" + second + "\n-->\n```\n\nWrite 2–4 prompts, each a short directive sentence phrased as something the user might say next." + autoCommitClause;
        }
        if (impl == Impl.V2_3) {
            return "## Suggested Next Steps\n\nAt the end of your response, offer the user clear next actions as a `<!-- suggested-prompts ... -->` HTML comment block:\n\n```\n<!-- suggested-prompts\nHold off on opening the PR until I have reviewed the diff.\nSkip the verifier pass and open the PR now.\n-->\n```\n\nWrite 2–4 prompts, each a short directive sentence phrased as something the user might say next. Never suggest a step you already said you will take — the user does not need to ask for it. Instead give the user levers on your plan: a hold or constraint (\"Do not open the PR even if the verifier approves\"), an alternative path, a scope change, or a decision only they can make." + autoCommitClause;
        }
        return "## Suggested Next Steps\n\nAt the end of your response, offer the user clear next actions as a `<!-- suggested-prompts ... -->` HTML comment block:\n\n```\n<!-- suggested-prompts\nHold off on merging [#5034](https://github.com/owner/repo/pull/5034) until I have reviewed the diff.\nSkip the verifier pass and open the PR now.\n-->\n```\n\nWrite 2–4 prompts, each a short directive sentence phrased as something the user might say next. Never suggest a step you already said you will take — the user does not need to ask for it. Instead give the user levers on your plan: a hold or constraint (\"Do not open the PR even if the verifier approves\"), an alternative path, a scope change, or a decision only they can make. You may write markdown inline links `[label](url)` inside a prompt so PR and issue references render as clickable links (e.g. `[#5034](https://github.com/owner/repo/pull/5034)`); a bare `#5034` or bare URL is not linkified. Keep each prompt's visible text (link labels, not URLs) short — well under 200 characters — or the prompt is dropped." + autoCommitClause;
    }

    // ---- turn envelope (agent_manager::build_turn_prompt) ---------------------------------------

    String firstTurnPrependBlock(String prompt) {
        return "<system>\n" + prompt + "\n</system>";
    }

    String snapshotLine(String json) {
        return "current ws.agent.snapshot() => " + json;
    }

    static final String GENERIC_NAMING_TOOL_REFERENCE = "the `set_workspace_title` tool from the workspace MCP server";
    static final String GENERIC_AGENT_NAMING_TOOL_REFERENCE = "the `workspace_api` tool from the workspace MCP server";

    String namingToolReference(String providerId) {
        if (impl.ordinal() >= Impl.V3_14.ordinal()) {
            return agentNamingToolReference(providerId);
        }
        return switch (providerId) {
            case "auggie" -> "the `set_workspace_title_workspace-mcp` tool";
            case "opencode" -> "the `workspace-mcp_set_workspace_title` tool";
            default -> GENERIC_NAMING_TOOL_REFERENCE;
        };
    }

    String agentNamingToolReference(String providerId) {
        return switch (providerId) {
            case "auggie" -> "the `workspace_api_workspace-mcp` tool";
            case "opencode" -> "the `workspace-mcp_workspace_api` tool";
            default -> GENERIC_AGENT_NAMING_TOOL_REFERENCE;
        };
    }

    String namingNudge(String agentToolReference, String workspaceToolReference) {
        var instructions = new ArrayList<String>();
        boolean v314 = impl.ordinal() >= Impl.V3_14.ordinal();
        if (agentToolReference != null) {
            instructions.add("This agent still has a generated name. Early in your first turn, call `ws.workspace.setAgentName` through " + agentToolReference + " with a short 1–5 word task-specific name. Do this independently of workspace title naming and in parallel with information-gathering.");
        }
        if (workspaceToolReference != null) {
            instructions.add(v314 ? "This workspace needs a title. As your first action, call `ws.workspace.setTitle` through " + workspaceToolReference + " with a short 3–5 word sentence-case title describing the task. This can be called in parallel with information-gathering." : "This workspace needs a title. As your first action, call " + workspaceToolReference + " with a short 3–5 word sentence-case title describing the task. This can be called in parallel with information-gathering.");
        }
        return "<system>\n" + String.join("\n", instructions) + "\n</system>";
    }

    String roleReminderPrefix(String name, String reminder) {
        return "[Role Reminder: You are a " + name + ". " + reminder + "]";
    }

    static final String GOAL_TAG = "conversation-goal";

    /** {@code conversation_goal_block}: from 3.17 on. */
    String conversationGoalBlock(String goal) {
        if (impl != Impl.V3_17) {
            return null;
        }
        return "[Conversation goal, set by the user. Keep working toward it; newer explicit user instructions take precedence.]\n<"
                + GOAL_TAG
                + ">\n"
                + escapeGoalClosingTag(goal)
                + "\n</"
                + GOAL_TAG
                + ">";
    }

    /**
     * {@code escape_goal_closing_tag}: {@code </ conversation-goal} (any ASCII
     * case) becomes {@code <\/}.
     */
    static String escapeGoalClosingTag(String goal) {
        var out = new StringBuilder(goal.length());
        String rest = goal;
        int at;
        while ((at = rest.indexOf("</")) >= 0) {
            out.append(rest, 0, at);
            String after = rest.substring(at + 2);
            int k = 0;
            while (k < after.length() && Plugins.rustWhitespace(after.codePointAt(k))) {
                k += Character.charCount(after.codePointAt(k));
            }
            after = after.substring(k);
            boolean closes = after.length() >= GOAL_TAG.length();
            for (int i = 0;
                 closes && i < GOAL_TAG.length();
                 i++) {
                char c = after.charAt(i);
                char lower = c >= 'A' && c <= 'Z'
                        ? (char) (c + 32)
                        : c;
                closes = lower == GOAL_TAG.charAt(i);
            }
            out.append(closes ? "<\\/" : "</");
            rest = rest.substring(at + 2);
        }
        out.append(rest);
        return out.toString();
    }

    /** {@code lineage_note}: from 3.17 on. */
    String lineageNote(String parentId, String parentTitle) {
        if (impl != Impl.V3_17) {
            return null;
        }
        String title = singleLineName(parentTitle);
        title = (title == null ? "Untitled" : title).replace('"', '\'');
        return "[System: workspace lineage. This workspace was started from workspace " + parentId + " \"" + title + "\" (its parent). If it helps this task, read its spec, notes and agent conversations with ws.crossWorkspace.* (readNote, listNotes, listAgents, readConversation) or message its agents with ws.crossWorkspace.send; ws.workspace.details() lists the parent and any child workspaces. Not shown to the user.]";
    }

    /** {@code sender_machine_hint}: from 3.17 on. */
    String senderMachineHint(String currentDevice, String previousDevice) {
        if (impl != Impl.V3_17) {
            return null;
        }
        String current = singleLineName(currentDevice);
        if (current == null) {
            return null;
        }
        String previous = singleLineName(previousDevice);
        if (previous != null) {
            return "[System: The user switched devices and is now messaging from " + current + " (previously " + previous + ").]";
        }
        return "[System: The user is messaging from " + current + ".]";
    }

    String setupInProgressNotice(String terminalName) {
        return "[System: workspace setup is still running — the setup script is executing in the \"" + terminalName + "\" terminal. Worktree contents (submodules, tooling, generated files) are provisional while ws.workspace.details().setupStatus.state is \"pending\" or \"running\". Do not diagnose missing files or tools as bugs yet: wait with a self-checking background hook (ws.hook.schedule) that reads ws.workspace.details().setupStatus and dispatches as soon as state is anything other than \"pending\" or \"running\" (\"completed\", \"failed\", \"skipped\", or \"unknown\"), then re-check the worktree.]";
    }

    String setupFailedNotice(Long exitCode, String terminalName) {
        String outcome = exitCode != null ? "the setup script exited with code " + exitCode : "the setup script failed before it exited (no exit code)";
        return "[System: workspace setup failed — " + outcome + ". Its output is in the \"" + terminalName + "\" terminal (ws.terminal.list / ws.terminal.readOutput). The worktree may be missing submodules or tooling: read that output before diagnosing missing files, and tell the user setup needs attention.]";
    }

    /** {@code TurnEnvelopeParams}: each optional layer, then the body. */
    record TurnEnvelope(
            String firstTurnPrepend,
            String snapshotLine,
            String setupNotice,
            String stdinContext,
            String namingNudge,
            String lineageNote,
            String senderMachineHint,
            String roleReminder,
            String conversationGoal,
            String body) {}

    /** {@code compose_turn_prompt}: inside-out layering joined by blank lines. */
    String composeTurnPrompt(TurnEnvelope p) {
        if (impl == Impl.V3_17) {
            if (p.lineageNote() != null || p.senderMachineHint() != null) {
                var parts = new ArrayList<String>(3);
                if (p.lineageNote() != null) {
                    parts.add(p.lineageNote());
                }
                if (p.senderMachineHint() != null) {
                    parts.add(p.senderMachineHint());
                }
                if (p.namingNudge() != null) {
                    parts.add(p.namingNudge());
                }
                String merged = String.join("\n\n", parts);
                return composeTurnPrompt(
                        new TurnEnvelope(
                                p.firstTurnPrepend(),
                                p.snapshotLine(),
                                p.setupNotice(),
                                p.stdinContext(),
                                merged,
                                null,
                                null,
                                p.roleReminder(),
                                p.conversationGoal(),
                                p.body()));
            }
            if (p.conversationGoal() != null) {
                p = new TurnEnvelope(
                        p.firstTurnPrepend(),
                        p.snapshotLine(),
                        p.setupNotice(),
                        p.stdinContext(),
                        p.namingNudge(),
                        null,
                        null,
                        p.roleReminder(),
                        null,
                        p.conversationGoal() + "\n\n" + p.body());
            }
        }
        String text = p.roleReminder() != null ? p.roleReminder() + "\n\n" + p.body() : p.body();
        if (p.namingNudge() != null) {
            text = p.namingNudge() + "\n\n" + text;
        }
        if (p.stdinContext() != null) {
            text = "Context:\n" + p.stdinContext() + "\n\n---\n\n" + text;
        }
        if (p.setupNotice() != null) {
            text = p.setupNotice() + "\n\n" + text;
        }
        if (p.snapshotLine() != null) {
            text = p.snapshotLine() + "\n\n" + text;
        }
        return p.firstTurnPrepend() != null ? p.firstTurnPrepend() + "\n\n" + text : text;
    }
}
