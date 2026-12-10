package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

import dev.intentapp.intentd.service.InstalledCli.Cli;
import dev.intentapp.intentd.service.InstalledCli.Context;
import dev.intentapp.intentd.service.InstalledCli.DiscoveryError;
import dev.intentapp.intentd.service.ProviderArgs.Inputs;

/**
 * intentd's real-provider launch ({@code resolve_spawn_parts}, {@code
 * resolve_launch_binaries}, {@code intent_acp::spawn::build_command_in},
 * {@code prepare_installed_launch}): which executable runs (pinned npx for
 * npx-only adapters; else the configured, native or PATH binary; else the
 * provider's npx fallback package; else the bare command), its arguments, and
 * its environment (provider env, captured login-shell credentials, the Codex
 * subagent policy, the enhanced PATH; Codex / Claude Code through their
 * installed-CLI context).
 */
final class ProviderLaunch {
    private ProviderLaunch() {}

    static final String NODE_REQUIREMENT = "Node.js 22+";

    /** A launch ready to start. */
    static final class Launch {
        Map<String, Object> config;
        String providerId;
        String model;
        String effort;
        List<String> argv = new ArrayList<>();
        Map<String, String> env;
        Path processCwd;
        Path sessionCwd;
        Path npxDir;
        boolean viaNpx;

        /** Remove the npx launch dir (after the tree is reaped). */
        void release() {
            if (npxDir != null) {
                AdapterProbe.deleteTree(npxDir);
            }
        }
    }

    static final class Failure extends Exception {
        Failure(String message) {
            super(message, null, false, false);
        }
    }

    /** {@code provider_local_model_target}. */
    static String localModelTarget(String providerId, String stored) {
        if (stored == null) {
            return null;
        }
        String id = stored;
        int colon = stored.indexOf(':');
        if (colon >= 0) {
            if (!stored.substring(0, colon).equals(providerId)) {
                return null;
            }
            id = stored.substring(colon + 1);
        }
        if (id.isEmpty() || ModelNames.asciiEqIgnoreCase(id, "default") || id.chars().anyMatch(Character::isWhitespace)) {
            return null;
        }
        return id;
    }

    /**
     * {@code split_codex_model_effort}: {@code base/effort} or {@code
     * base[effort]}.
     */
    static String[] splitCodexModelEffort(String model) {
        int slash = model.indexOf('/');
        if (slash >= 0) {
            return new String[] {model.substring(0, slash), model.substring(slash + 1)};
        }
        if (model.endsWith("]")) {
            String inner = model.substring(0, model.length() - 1);
            int open = inner.indexOf('[');
            if (open >= 0) {
                String base = inner.substring(0, open);
                String effort = inner.substring(open + 1);
                if (!base.isEmpty() && !base.contains("]")) {
                    for (String level : List.of("none", "low", "medium", "high", "xhigh", "max",
                            "ultra")) {
                        if (ModelNames.asciiEqIgnoreCase(effort, level)) {
                            return new String[] {base, level};
                        }
                    }
                }
            }
        }
        return new String[] {model, null};
    }

    /** {@code session_model_effort}. */
    static String sessionModelEffort(Map<String, Object> config, String model, String explicit) {
        if (explicit != null && !SkillService.rustTrim(explicit).isEmpty()) {
            return explicit;
        }
        if (!Boolean.TRUE.equals(config.get("configOptionModelStripsEffort"))) {
            return null;
        }
        String target = localModelTarget((String) config.get("id"), model);
        return target == null ? null : splitCodexModelEffort(target)[1];
    }

    /** The primary-binary provider ({@code unsloth} rides {@code opencode}). */
    static String primaryBinaryProviderId(Map<String, Object> config) {
        return "unsloth".equals(config.get("id")) ? "opencode" : (String) config.get("id");
    }

    /**
     * The stored model without a {@code provider:} prefix (null when blank or
     * whitespace).
     */
    static String bareModel(String storedModel) {
        if (storedModel == null) {
            return null;
        }
        int colon = storedModel.indexOf(':');
        String model = colon >= 0 ? storedModel.substring(colon + 1) : storedModel;
        return model.isEmpty() || model.chars().anyMatch(Character::isWhitespace)
                ? null
                : model;
    }

    /**
     * Build the launch for a session's provider. {@code rulesFile} is the
     * system prompt file for rules-file / env-config providers.
     */
    static Launch build(
            String selection,
            String storedModel,
            String storedEffort,
            Path cwd,
            String permissionPolicy,
            Function<String, Object> setting,
            String rulesFile)
            throws Failure {
        return build(selection, storedModel, storedEffort, cwd, permissionPolicy, setting,
                rulesFile, null, null);
    }

    /** {@link #build} with the agent's MCP config file / opencode MCP block. */
    static Launch build(
            String selection,
            String storedModel,
            String storedEffort,
            Path cwd,
            String permissionPolicy,
            Function<String, Object> setting,
            String rulesFile,
            String mcpConfigFile,
            String envMcpConfig)
            throws Failure {
        return build(selection, storedModel, storedEffort, cwd, permissionPolicy, setting,
                rulesFile, mcpConfigFile, envMcpConfig, null);
    }

    /**
     * {@link #build} with the selection's resolved profile overlay (PROTOCOL
     * §5.54): it beats the inherited and captured environment but never
     * Intent's own wiring.
     */
    static Launch build(
            String selection,
            String storedModel,
            String storedEffort,
            Path cwd,
            String permissionPolicy,
            Function<String, Object> setting,
            String rulesFile,
            String mcpConfigFile,
            String envMcpConfig,
            ProfileEnv profile)
            throws Failure {
        String providerId = selection.contains("@") ? selection.substring(0, selection.indexOf('@')) : selection;
        Map<String, Object> config = ProviderService.provider(providerId);
        if (config == null) {
            throw new Failure("unknown provider: " + providerId);
        }
        var l = new Launch();
        l.config = config;
        l.providerId = providerId;
        l.sessionCwd = cwd;
        String model = storedModel;
        if (model != null) {
            int colon = model.indexOf(':');
            model = colon >= 0 ? model.substring(colon + 1) : model;
            if (model.isEmpty() || model.chars().anyMatch(Character::isWhitespace)) {
                model = null;
            }
        }
        String effort = storedEffort != null && !SkillService.rustTrim(storedEffort).isEmpty()
                ? storedEffort
                : null;
        l.effort = sessionModelEffort(config, model, effort);
        if (model != null && Boolean.TRUE.equals(config.get("configOptionModelStripsEffort"))) {
            model = splitCodexModelEffort(model)[0];
        }
        l.model = model;

        // Binaries: resolve_launch_binaries.
        Map<String, String> paths = new TreeMap<>();
        if (setting.apply("providers.paths") instanceof Map<?, ?> m) {
            m.forEach((k, v) -> {
                if (k instanceof String key && v instanceof String val && !SkillService.rustTrim(val).isEmpty()) {
                    paths.put(key, val);
                }
            });
        }
        Path binary = null;
        Path npx = null;
        String npxPackage = null;
        if (config.get("npxOnlyPackage") instanceof String pinned) {
            npx = providerId.equals("codex") ? ProviderDiscovery.findCodexNpx() : ProviderDiscovery.findNpx();
            if (npx == null) {
                throw new Failure("invalid input: "
                        + (providerId.equals("codex") ? ModelCatalog.missingAdapterMessage("codex") : "npx not found — " + NODE_REQUIREMENT + " is required to run " + config.get("displayName") + ". Install Node.js (which provides npx) and try again."));
            }
            npxPackage = pinned;
        } else {
            String owner = primaryBinaryProviderId(config);
            binary = ProviderDiscovery.findProviderBinary(owner, (String) config.get("command"), paths.get(owner));
            if (binary == null && config.get("fallbackNpxPackage") instanceof String pkg) {
                npx = ProviderDiscovery.findNpx();
                if (npx != null) {
                    npxPackage = pkg;
                }
            }
        }
        l.viaNpx = binary == null && npx != null && npxPackage != null;
        if (l.viaNpx) {
            String stale = ModelCatalog.staleNpxReason(npx);
            if (stale != null) {
                throw new Failure(stale);
            }
        }

        // Arguments: build_args.
        Path program = l.viaNpx ? npx : binary;
        String command = program != null
                ? program.toString()
                : (String) config.get("command");
        l.argv.add(command);
        if (l.viaNpx) {
            l.argv.addAll(AdapterProbe.npxRunArgs(npxPackage));
        }
        boolean rulesFlag = "RulesFileFlag".equals(config.get("injectionMechanism"));
        l.argv.addAll(
                ProviderArgs.buildArgs(
                        config,
                        new Inputs(model, rulesFlag ? rulesFile : null, mcpConfigFile, false,
                                List.of())));

        // Environment: build_command_in.
        Long heap = setting.apply("agents.acpNodeMaxOldSpaceMb") instanceof Number n ? n.longValue() : null;
        String envRules = "EnvConfig".equals(config.get("injectionMechanism")) ? rulesFile : null;
        var providerEnv = ProviderArgs.buildEnvForSpawn(config, model, envRules, envMcpConfig, l.viaNpx, heap);
        if (providerId.equals("codex") && !"allow".equals(permissionPolicy) && providerEnv.containsKey(ProviderArgs.CODEX_INITIAL_AGENT_MODE_ENV)) {
            providerEnv.put(ProviderArgs.CODEX_INITIAL_AGENT_MODE_ENV, "workspace-write");
        }
        var explicit = new TreeMap<String, String>(providerEnv);
        var inherited = System.getenv();
        PathUtils.loginShellCredentials()
                .env()
                .forEach((k, v) -> {
                    if (!providerEnv.containsKey(k)
                            && !inherited.containsKey(k)
                            && (profile == null || !profile.controls(k))) {
                        explicit.put(k, v);
                    }
                });
        if (providerId.equals("codex")) {
            explicit.put("CODEX_CONFIG", InstalledCli.CODEX_SUBAGENT_POLICY_CONFIG);
        }
        explicit.put("PATH", ProviderDiscovery.spawnPath(program));
        if (l.viaNpx) {
            try {
                l.npxDir = AdapterProbe.createNpxLaunchDir();
            } catch (IOException e) {
                throw new Failure(command + ": cannot create npx launch directory: " + FileService.ioText(e));
            }
            String preload = l.npxDir.resolve(AdapterProbe.NPX_ENV_PRELOAD_FILE)
                              .toString()
                              .replace("\\", "\\\\")
                              .replace("\"", "\\\"");
            String entry = "--require \"" + preload + "\"";
            String current = explicit.containsKey("NODE_OPTIONS") ? explicit.get("NODE_OPTIONS") : inherited.getOrDefault("NODE_OPTIONS", "");
            explicit.put("NODE_OPTIONS", current.isEmpty() ? entry : current + " " + entry);
            explicit.put(AdapterProbe.NPX_ENV_PRELOAD_ENV, entry);
            l.processCwd = l.npxDir;
        } else {
            l.processCwd = cwd;
        }
        var env = new TreeMap<String, String>(inherited);
        if (profile != null) {
            profile.applyTo(env);
        }
        String geminiDir = env.remove("INTENTD_ANTIGRAVITY_GEMINI_DIR");
        if (geminiDir != null && !geminiDir.isBlank() && "antigravity".equals(providerId)) {
            l.argv.add("--gemini-dir");
            l.argv.add(geminiDir);
        }
        env.putAll(explicit);
        if (l.viaNpx) {
            env.keySet().removeIf(AdapterProbe::isNpmWorkspaceSelectorEnv);
        }

        // Codex / Claude Code: the installed-CLI context (bundled copy when missing or too old).
        var cli = Cli.forProvider(providerId);
        if (cli != null) {
            try {
                var context = Context.discoverOrBundled(cli, true);
                var launchEnv = new TreeMap<String, String>();
                context.apply(launchEnv, Map.of());
                if (profile != null) {
                    profile.applyTo(launchEnv);
                }
                launchEnv.putAll(explicit);
                context.applySelection(launchEnv);
                if (l.viaNpx) {
                    launchEnv.keySet().removeIf(AdapterProbe::isNpmWorkspaceSelectorEnv);
                }
                context.selectLaunch(launchEnv, l.processCwd);
                context.applySelection(launchEnv);
                env = launchEnv;
            } catch (DiscoveryError e) {
                l.release();
                throw new Failure("invalid input: " + e.getMessage());
            } catch (IOException e) {
                l.release();
                throw new Failure("invalid input: " + e.getMessage());
            }
        }
        l.env = env;
        return l;
    }

    /** {@code build_session_meta}. */
    static Map<String, Object> sessionMeta(String providerId, String systemPrompt, String sessionTitle,
            boolean orchestrator) {
        var meta = new LinkedHashMap<String, Object>();
        switch (providerId) {
            case "claude-code" -> {
                var disallowed = new ArrayList<Object>(List.of("Task"));
                if (orchestrator) {
                    disallowed.addAll(List.of("Edit", "Write", "NotebookEdit"));
                }
                var options = new LinkedHashMap<String, Object>();
                options.put("disallowedTools", disallowed);
                var claude = new LinkedHashMap<String, Object>();
                claude.put("options", options);
                meta.put("claudeCode", claude);
                if (systemPrompt != null) {
                    String p = SkillService.rustTrim(systemPrompt);
                    if (!p.isEmpty()) {
                        meta.put("systemPrompt", p);
                    }
                }
                return meta;
            }
            case "codex" -> {
                String t = sessionTitle == null ? "" : SkillService.rustTrim(sessionTitle);
                if (t.isEmpty()) {
                    return null;
                }
                meta.put("sessionTitle", t);
                return meta;
            }
            case "antigravity" -> {
                var ag = new LinkedHashMap<String, Object>();
                ag.put("eagerMcpServers", List.of("workspace-mcp"));
                if (sessionTitle != null && systemPrompt != null) {
                    String p = SkillService.rustTrim(systemPrompt);
                    if (!p.isEmpty()) {
                        var append = new LinkedHashMap<String, Object>();
                        append.put("append", p);
                        ag.put("systemPrompt", append);
                    }
                }
                meta.put("antigravity", ag);
                return meta;
            }
            default -> {
                return null;
            }
        }
    }

    /**
     * {@code session/load} {@code _meta} (#4278): keep {@code workspace-mcp}
     * eager on Antigravity.
     */
    static Map<String, Object> sessionLoadMeta(String providerId) {
        if ("antigravity".equals(providerId)) {
            var ag = new LinkedHashMap<String, Object>();
            ag.put("eagerMcpServers", List.of("workspace-mcp"));
            var meta = new LinkedHashMap<String, Object>();
            meta.put("antigravity", ag);
            return meta;
        }
        return null;
    }

    /**
     * {@code select_preferred_mode}: the provider's mapped bypass mode, else
     * {@code bypassPermissions}.
     */
    static String preferredBypassMode(Map<String, Object> config, Object modes) {
        if (!(modes instanceof Map<?, ?> state) || !(state.get("availableModes") instanceof List<?> available)) {
            return null;
        }
        var ids = new ArrayList<String>();
        for (Object m : available) {
            if (m instanceof Map<?, ?> mm && mm.get("id") instanceof String id) {
                ids.add(id);
            }
        }
        if (config.get("modeMap") instanceof Map<?, ?> map && map.get("bypass") instanceof String mapped && ids.contains(mapped)) {
            return mapped;
        }
        if (config.get("modeMap") instanceof List<?> pairs) {
            for (Object p : pairs) {
                if (p instanceof List<?> pair
                        && pair.size() == 2
                        && "bypass".equals(pair.get(0))
                        && ids.contains(pair.get(1))) {
                    return (String) pair.get(1);
                }
            }
        }
        return ids.contains("bypassPermissions") ? "bypassPermissions" : null;
    }
}
