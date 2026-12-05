package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.Instructions.InstructionSet;
import dev.intentapp.intentd.service.PromptBreakdown.Assembled;
import dev.intentapp.intentd.service.PromptBreakdown.Tag;
import dev.intentapp.intentd.service.SkillCatalog.Environment;
import dev.intentapp.intentd.service.SkillCatalog.HiddenSkill;
import dev.intentapp.intentd.service.SkillService.Meta;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * The agent system prompt (intentd {@code rules::assemble_system_prompt_layers}):
 * the session's harness picks the doctrine, texts and context surfaces; the
 * layers are the settings overrides, the doctrine (or {@code
 * .intent/agent-rules/<type>.md}), the repository rules file, {@code
 * .intent/config.json} instructions, the RTK hint, the skills block, the
 * specialist role, the commit policy, the role reminder, structured
 * questions and suggested next steps, joined by the harness separator.
 *
 * <p>Not ported yet: the workspace API reference layer (the agent's MCP
 * server), native rule loading by Claude Code / Codex (no rule executor:
 * every rules file is injected, as for the mock provider), the remote
 * parent-work layer and the prompt breakdown.
 */
final class SystemPrompt {
    private SystemPrompt() {}

    /** {@code CHIEF_WORKSPACE_ID}. */
    static final String CHIEF_WORKSPACE_ID = "__chief__";

    /** {@code END_USER_RULES_KEY}. */
    static final String END_USER_RULES_KEY = "endUserRules";

    /** {@code SpecialistPromptInjection}. */
    record Specialist(String behaviorPrompt, String specialistName, String roleReminder) {}

    /** The inputs of one assembly. */
    record Inputs(
            Path workspacePath,
            String agentType,
            Specialist specialist,
            boolean isSubAgent,
            boolean autoCommitEnabled,
            boolean rtkEnabled,
            Predicate<String> feature,
            WorkspaceRow workspace,
            String harnessVersion,
            String sessionWorkspaceId,
            boolean skipAutoCommit,
            Environment skills,
            NativeRules.Executor executor,
            String workspaceApiSection) {}

    /**
     * {@code assemble_system_prompt_sections}: the prompt, or null when no
     * layer applies.
     */
    static String assemble(Store store, Inputs in) {
        var a = assembleDetailed(store, in);
        return a == null ? null : a.prompt;
    }

    /**
     * {@code assemble_system_prompt_sections}: the prompt with a section tag
     * per layer (the {@code promptBreakdown}), or null when no layer applies.
     */
    static Assembled assembleDetailed(Store store, Inputs in) {
        Harness harness = Harness.resolve(in.harnessVersion());
        var tags = new ArrayList<Tag>();
        var providerSections = new ArrayList<Map<String, Object>>();
        var hidden = new ArrayList<HiddenSkill>();
        var set = Instructions.forHarness(harness.version);
        String chiefWorkspace = in.sessionWorkspaceId() != null
                ? in.sessionWorkspaceId()
                : in.workspace() != null ? in.workspace().id() : null;
        String assistant = CHIEF_WORKSPACE_ID.equals(chiefWorkspace) ? set.assistant() : null;
        boolean plainFolder = set.plainFolder() != null && in.workspace() != null && in.workspace().flag("plain_folder");
        Map<String, Object> overrides = readOverrides(store);
        var parts = new ArrayList<String>();
        String base = enabledOverride(overrides, "base-system-prompt");
        if (base != null) {
            parts.add(base);
            tags.add(Tag.user("base-override", "Base prompt override"));
        }
        if (assistant != null) {
            parts.add(assistant);
            tags.add(Tag.intent("assistant-instructions", "Assistant instructions"));
        } else {
            String specialization = specializationRules(set, overrides, in.workspacePath(), in.agentType(),
                    in.feature(), plainFolder);
            if (!SkillService.rustTrim(specialization).isEmpty()) {
                parts.add(specialization);
                tags.add(specializationTag(overrides, in.workspacePath(), in.agentType()));
            }
            String wsOverride = enabledOverride(overrides, "workspace");
            if (wsOverride != null) {
                parts.add(wsOverride);
                tags.add(Tag.user("workspace-override", "Workspace prompt override"));
            }
            if (in.workspacePath() != null) {
                // Harness 3.10 (and 3.12 on): a picked rule file the provider loads by itself is not injected.
                String[] rules = Harness.usesSkillCatalog(harness.version) ? workspaceRulesNativeAware(in.workspacePath(), in.executor()) : workspaceRulesV1(in.workspacePath());
                if (Harness.usesSkillCatalog(harness.version)) {
                    providerSections.addAll(nativeRuleSections(in.workspacePath(), in.executor()));
                }
                if (rules != null && !SkillService.rustTrim(rules[0]).isEmpty()) {
                    parts.add(harness.userRulesWrapper(rules[0], rules[1]));
                    tags.add(repoRulesTag(rules[1], in.workspacePath()));
                }
            }
            if (in.workspace() != null) {
                Path repo = GitService.worktreePath(in.workspace());
                if (repo != null) {
                    if (RepoConfigFile.read(repo).get("instructions") instanceof String instructions && !SkillService.rustTrim(instructions).isEmpty()) {
                        parts.add(harness.userRulesWrapper(instructions, repo + "/.intent/config.json"));
                        tags.add(Tag.user("repo-config", "Repo config instructions").hint("edit-repo-rules", "Includes .intent/config.json"));
                    }
                }
            }
            if (in.rtkEnabled()) {
                List<String> subcommands = rtkSubcommands();
                if (!subcommands.isEmpty()) {
                    parts.add(harness.rtkInstructionLine(subcommands));
                    tags.add(Tag.intent("rtk", "RTK command hint"));
                }
            }
        }
        if ((in.workspace() != null || assistant != null) && in.skills() != null) {
            // A workspace without a checkout (the Assistant, which has no workspace row here) lists the
            // user-level skills only, as skill.list does (intentd 786c172e1).
            Path repo = in.workspace() == null ? null : GitService.worktreePath(in.workspace());
            List<Meta> skills = SkillService.discoverForPrompt(repo);
            String catalog;
            if (Harness.usesSkillCatalog(harness.version)) {
                var block = SkillCatalog.build(skills, in.skills());
                catalog = block.text();
                hidden.addAll(block.hidden());
            } else {
                catalog = SkillCatalog.buildV1(skills);
            }
            if (!SkillService.rustTrim(catalog).isEmpty()) {
                parts.add(catalog);
                tags.add(Tag.user("skills", "Skills"));
            }
        }
        // Truncating providers: the condensed workspace_api reference the compact tool description points at.
        if (in.workspaceApiSection() != null && !SkillService.rustTrim(in.workspaceApiSection()).isEmpty()) {
            parts.add(in.workspaceApiSection());
            tags.add(Tag.intent("ws-reference", "Workspace API reference"));
        }
        Specialist sp = in.specialist();
        String behavior = sp == null || sp.behaviorPrompt() == null
                ? null
                : SkillService.rustTrim(sp.behaviorPrompt());
        if (behavior != null && !behavior.isEmpty()) {
            parts.add(harness.specialistRoleSection(behavior));
            tags.add(Tag.user("specialist-prompt", "Specialist prompt"));
        }
        if (assistant == null && !plainFolder) {
            parts.add(harness.commitPolicyClause());
            tags.add(Tag.intent("commit-policy", "Commit policy"));
        }
        String name = sp == null || sp.specialistName() == null
                ? null
                : SkillService.rustTrim(sp.specialistName());
        if (name != null && !name.isEmpty()) {
            String reminder = sp.roleReminder() == null ? null : SkillService.rustTrim(sp.roleReminder());
            parts.add(harness.roleReminderFooter(name,
                    reminder == null || reminder.isEmpty()
                            ? null
                            : reminder));
            tags.add(Tag.intent("role-reminder", "Role reminder"));
        }
        if (!in.isSubAgent()) {
            if (in.feature().test("structuredQuestions")) {
                parts.add(harness.askQuestionsBlock());
                tags.add(Tag.intent("ask-questions", "Asking the user questions")
                        .hint("agent-features", "Turn off Structured questions in Agent features"));
            }
            boolean effectiveAutoCommit = in.autoCommitEnabled() && !in.skipAutoCommit();
            if (assistant == null) {
                parts.add(plainFolder ? set.plainFolder().suggestedNextSteps() : harness.suggestedNextStepsBlock(effectiveAutoCommit));
                tags.add(Tag.intent("suggested-next-steps", "Suggested next steps"));
            }
        }
        if (parts.isEmpty()) {
            return null;
        }
        var assembled = Assembled.fromLayers(tags, parts, harness.joinPromptLayers(parts));
        assembled.providerSections.addAll(providerSections);
        assembled.hidden.addAll(hidden);
        return assembled;
    }

    /** {@code SpecializationSource::layer_tag}. */
    private static Tag specializationTag(Map<String, Object> overrides, Path workspacePath, String agentType) {
        if (enabledOverride(overrides, agentType) != null) {
            return Tag.user("agent-rules-override", "Agent instructions override");
        }
        if (workspacePath != null) {
            String content = readUtf8(workspacePath.resolve(".intent")
                    .resolve("agent-rules")
                    .resolve(agentType + ".md"));
            if (content != null && !SkillService.rustTrim(content).isEmpty()) {
                return Tag.user("agent-rules-file", "Agent instructions file").hint("edit-repo-rules", "Includes .intent/agent-rules");
            }
        }
        return Tag.intent("doctrine", "Intent instructions");
    }

    /**
     * {@code repo_rules_tag}: the rule file (or folder) relative to the
     * workspace.
     */
    private static Tag repoRulesTag(String source, Path workspacePath) {
        Path p = Path.of(source);
        String shown;
        if (workspacePath != null && p.startsWith(workspacePath) && !p.equals(workspacePath)) {
            shown = workspacePath.relativize(p).toString();
        } else {
            shown = p.getFileName() != null ? p.getFileName().toString() : source;
        }
        return Tag.user("repo-rules", "Repo rules").hint("edit-repo-rules", "Includes " + shown);
    }

    /**
     * {@code native_repo_rule_sections}: one provider section per provider that
     * loads rule files itself.
     */
    private static List<Map<String, Object>> nativeRuleSections(Path ws, NativeRules.Executor executor) {
        var byProvider = new LinkedHashMap<String, List<RuleFile>>();
        for (var f : listRuleFiles(ws)) {
            String provider = NativeRules.nativeLoader(f.source(), ws, executor);
            if (provider != null) {
                byProvider.computeIfAbsent(provider, k -> new ArrayList<>()).add(f);
            }
        }
        var out = new ArrayList<Map<String, Object>>();
        byProvider.forEach((provider, files) -> {
            long chars = files.stream()
                              .mapToLong(f -> PromptBreakdown.chars(f.content()))
                              .sum();
            var tag = Tag.user("repo-rules", "Repo rules: loaded natively by " + provider).hint("edit-repo-rules", "Includes " + String.join(", ",
                    files.stream()
                         .map(RuleFile::source)
                         .toList()));
            out.add(PromptBreakdown.providerSection(tag, chars));
        });
        return out;
    }

    /**
     * {@code with_provider_prompt_note}: the provider's prompt note after the
     * prompt.
     */
    static String withProviderNote(String prompt, String providerId) {
        var p = ProviderService.provider(providerId);
        if (p != null && p.get("systemPromptNote") instanceof String note) {
            return SkillService.rustTrimEnd(prompt) + "\n\n" + note;
        }
        return prompt;
    }

    // ---- settings overrides -----------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    static Map<String, Object> readOverrides(Store store) {
        String raw = store.tx(db -> store.getSetting(db, END_USER_RULES_KEY)).orElse(null);
        if (raw == null) {
            return Map.of();
        }
        try {
            return Json.parse(raw) instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
        } catch (RuntimeException e) {
            return Map.of();
        }
    }

    /** {@code enabled_override}: an enabled, non-blank override's content. */
    static String enabledOverride(Map<String, Object> overrides, String ruleType) {
        if (!(overrides.get(ruleType) instanceof Map<?, ?> cfg)) {
            return null;
        }
        if (Boolean.FALSE.equals(cfg.get("enabled"))) {
            return null;
        }
        String content = cfg.get("content") instanceof String s ? s : "";
        return SkillService.rustTrim(content).isEmpty() ? null : content;
    }

    /**
     * {@code get_specialization_rules_sourced}: a settings override, a
     * workspace file, else the doctrine.
     */
    static String specializationRules(InstructionSet set, Map<String, Object> overrides, Path workspacePath,
            String agentType, Predicate<String> feature, boolean plainFolder) {
        String override = enabledOverride(overrides, agentType);
        if (override != null) {
            return override;
        }
        if (workspacePath != null) {
            String content = readUtf8(workspacePath.resolve(".intent")
                    .resolve("agent-rules")
                    .resolve(agentType + ".md"));
            if (content != null && !SkillService.rustTrim(content).isEmpty()) {
                return content;
            }
        }
        return Instructions.withCommon(set, agentType, feature, plainFolder);
    }

    // ---- repository rules (workspace_rules_v1) ------------------------------------------------------

    private record RuleFile(String source, String path, String content) {}

    /** {@code std::fs::read_to_string}: strict UTF-8; null when unreadable. */
    static String readUtf8(Path p) {
        try {
            if (!Files.isRegularFile(p)) {
                return null;
            }
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(Files.readAllBytes(p)))
                    .toString();
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    private static List<RuleFile> listRuleFiles(Path ws) {
        var out = new ArrayList<RuleFile>();
        for (String rel : List.of("CLAUDE.md", "AGENTS.md", ".intent/guidelines.md", ".augment/guidelines.md")) {
            Path abs = ws.resolve(rel);
            String content = readUtf8(abs);
            if (content != null) {
                out.add(new RuleFile(rel, abs.toString(), content));
            }
        }
        for (String dir : List.of(".intent/rules", ".augment/rules")) {
            Path d = ws.resolve(dir);
            var md = new ArrayList<Path>();
            try (var entries = Files.list(d)) {
                entries.filter(p -> p.getFileName()
                                     .toString()
                                     .endsWith(".md"))
                       .forEach(md::add);
            } catch (IOException | RuntimeException e) {
                continue;
            }
            md.sort((a, b) -> a.toString().compareTo(b.toString()));
            for (Path abs : md) {
                String content = readUtf8(abs);
                if (content != null) {
                    out.add(new RuleFile(dir + "/" + abs.getFileName(), abs.toString(), content));
                }
            }
        }
        return out;
    }

    private static boolean rulesDirFile(RuleFile f) {
        return f.source().startsWith(".intent/rules/") || f.source().startsWith(".augment/rules/");
    }

    /** {@code strip_frontmatter}. */
    static String stripFrontmatter(String content) {
        if (content.startsWith("---")) {
            String rest = content.substring(3);
            int end = rest.indexOf("---");
            if (end >= 0) {
                String tail = rest.substring(end + 3);
                int k = 0;
                while (k < tail.length() && Plugins.rustWhitespace(tail.codePointAt(k))) {
                    k += Character.charCount(tail.codePointAt(k));
                }
                return tail.substring(k);
            }
        }
        return content;
    }

    /**
     * {@code workspace_rules_v1}'s injected rules: the first top-level rules
     * file, else every rules-directory file joined (front matter stripped);
     * {content, source} or null.
     */
    static String[] workspaceRulesV1(Path ws) {
        var files = listRuleFiles(ws);
        for (var f : files) {
            if (!rulesDirFile(f)) {
                return new String[] {f.content(), f.path()};
            }
        }
        var joined = new ArrayList<String>();
        boolean intent = false;
        for (var f : files) {
            if (rulesDirFile(f)) {
                joined.add(stripFrontmatter(f.content()));
                intent |= f.source().startsWith(".intent/rules/");
            }
        }
        if (joined.isEmpty()) {
            return null;
        }
        Path dir = intent ? ws.resolve(".intent").resolve("rules") : ws.resolve(".augment").resolve("rules");
        return new String[] {String.join("\n\n---\n\n", joined), dir.toString()};
    }

    /**
     * {@code workspace_rules_native_aware}: {@link #workspaceRulesV1}'s pick,
     * except that a picked single file the executing provider loads by itself
     * is not injected (the next file is not promoted).
     */
    static String[] workspaceRulesNativeAware(Path ws, NativeRules.Executor executor) {
        var files = listRuleFiles(ws);
        for (var f : files) {
            if (!rulesDirFile(f)) {
                return NativeRules.nativeLoader(f.source(), ws, executor) != null ? null : new String[] {f.content(), f.path()};
            }
        }
        return workspaceRulesV1(ws);
    }

    // ---- RTK -------------------------------------------------------------------------------------

    static final List<String> RTK_EXCLUDED = List.of(
            "smart",
            "err",
            "summary",
            "init",
            "config",
            "gain",
            "cc-economics",
            "discover",
            "learn",
            "proxy",
            "verify",
            "hook-audit",
            "rewrite",
            "help",
            "read",
            "test",
            "json",
            "deps",
            "env",
            "log",
            "lint",
            "format",
            "next");

    private static volatile List<String> rtkCache;

    /**
     * {@code detect_rtk}: cached; {@code rtk help}'s commands, or empty when
     * rtk is missing.
     */
    static List<String> rtkSubcommands() {
        List<String> cached = rtkCache;
        if (cached != null) {
            return cached;
        }
        List<String> found = List.of();
        try {
            Process which = new ProcessBuilder("which", "rtk")
                    .redirectErrorStream(true)
                    .start();
            if (which.waitFor(2, TimeUnit.SECONDS) && which.exitValue() == 0) {
                Process help = new ProcessBuilder("rtk", "help").start();
                if (help.waitFor(2, TimeUnit.SECONDS) && help.exitValue() == 0) {
                    found = parseRtkHelp(new String(help.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
                } else {
                    help.destroyForcibly();
                }
            } else {
                which.destroyForcibly();
            }
        } catch (IOException e) {
            found = List.of();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        rtkCache = found;
        return found;
    }

    /** {@code parse_rtk_help}. */
    static List<String> parseRtkHelp(String output) {
        var out = new ArrayList<String>();
        boolean inCommands = false;
        for (String line : SkillService.lines(output)) {
            String trimmed = SkillService.rustTrim(line);
            if (trimmed.equalsIgnoreCase("commands:") || trimmed.equalsIgnoreCase("available commands:")) {
                inCommands = true;
                continue;
            }
            if (inCommands && (trimmed.isEmpty() || Character.isUpperCase(trimmed.codePointAt(0)))) {
                if (!out.isEmpty()) {
                    break;
                }
                continue;
            }
            if (inCommands
                    && line.length() >= 2
                    && Plugins.rustWhitespace(line.codePointAt(0))
                    && Plugins.rustWhitespace(line.codePointAt(Character.charCount(line.codePointAt(0))))) {
                var words = line.strip().split("\\s+");
                if (words.length > 0 && !words[0].isEmpty() && !RTK_EXCLUDED.contains(words[0])) {
                    out.add(words[0]);
                }
            }
        }
        return out;
    }
}
