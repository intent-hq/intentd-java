package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.logging.Logger;

/**
 * intent-providers' {@code args.rs}: a provider's launch arguments (base args,
 * model, quiet, rules file, MCP config, removed tools) and spawn environment
 * (the Node heap cap, Codex's permission mode, Cortex's Electron flag, DSH
 * telemetry, opencode's inline config).
 */
final class ProviderArgs {
    private ProviderArgs() {}

    private static final Logger LOG = Logger.getLogger(ProviderArgs.class.getName());

    static final String MODEL_SENTINEL_DEFAULT = "default";
    static final int DEFAULT_MAX_OLD_SPACE_MB = 8192;
    static final String MAX_OLD_SPACE_ENV = "INTENTD_ACP_NODE_MAX_OLD_SPACE_MB";
    static final String CODEX_INITIAL_AGENT_MODE_ENV = "INITIAL_AGENT_MODE";

    /** {@code ArgInputs}. */
    record Inputs(String model, String rulesFile, String mcpConfigFile,
                  boolean quiet, List<String> toolsToRemove) {
        static Inputs of(String model) {
            return new Inputs(model, null, null, false, List.of());
        }
    }

    private static String str(Map<String, Object> config, String key) {
        return config.get(key) instanceof String s ? s : null;
    }

    private static boolean bool(Map<String, Object> config, String key) {
        return Boolean.TRUE.equals(config.get(key));
    }

    /** {@code build_provider_args}. */
    static List<String> buildArgs(Map<String, Object> config, Inputs in) {
        var args = new ArrayList<String>();
        if (config.get("baseArgs") instanceof List<?> base) {
            for (Object a : base) {
                args.add(String.valueOf(a));
            }
        }
        String modelFlag = str(config, "modelFlag");
        if (in.model() != null
                && modelFlag != null
                && !in.model().isEmpty()
                && !in.model().equals(MODEL_SENTINEL_DEFAULT)) {
            args.add(modelFlag);
            args.add(in.model());
        }
        if ("dsh".equals(config.get("id"))) {
            args.add("--patch");
            args.add(DshOverlay.launchOverlayArg());
        }
        String quiet = str(config, "quietFlag");
        if (in.quiet() && quiet != null && !args.contains(quiet)) {
            args.add(quiet);
        }
        String rulesFlag = str(config, "rulesFlag");
        if (bool(config, "supportsRulesFile") && rulesFlag != null && in.rulesFile() != null) {
            args.add(rulesFlag);
            args.add(in.rulesFile());
        }
        String mcpFlag = str(config, "mcpConfigFlag");
        if (bool(config, "supportsMcpConfig") && mcpFlag != null && in.mcpConfigFile() != null) {
            args.add(mcpFlag);
            args.add(in.mcpConfigFile());
        }
        String removeFlag = str(config, "removeToolFlag");
        if (removeFlag != null) {
            var seen = new ArrayList<String>();
            for (String tool : in.toolsToRemove()) {
                if (!tool.isEmpty() && !seen.contains(tool)) {
                    seen.add(tool);
                }
            }
            if (!seen.isEmpty()) {
                if ("CommaJoined".equals(config.get("removeToolStyle"))) {
                    args.add(removeFlag);
                    args.add(String.join(",", seen));
                } else {
                    for (String tool : seen) {
                        args.add(removeFlag);
                        args.add(tool);
                    }
                }
            }
        }
        return args;
    }

    /** {@code max_old_space_mb}: the env override, else the setting, else 8192. */
    static long maxOldSpaceMb(Long setting) {
        long fallback = setting != null ? setting : DEFAULT_MAX_OLD_SPACE_MB;
        String raw = System.getenv(MAX_OLD_SPACE_ENV);
        if (raw == null) {
            return fallback;
        }
        try {
            long v = Long.parseLong(SkillService.rustTrim(raw));
            if (v < 0 || v > 0xFFFF_FFFFL) {
                throw new NumberFormatException();
            }
            return v;
        } catch (NumberFormatException e) {
            LOG.warning("invalid " + MAX_OLD_SPACE_ENV + "; falling back to the configured cap");
            return fallback;
        }
    }

    /** {@code node_options_with_heap_cap}. */
    static String nodeOptionsWithHeapCap(String parent, long mb) {
        String flag = "--max-old-space-size=" + mb;
        String p = parent == null ? null : SkillService.rustTrim(parent);
        if (p == null || p.isEmpty()) {
            return flag;
        }
        if (p.contains("--max-old-space-size")) {
            return null;
        }
        return p + " " + flag;
    }

    /** {@code json_escape}. */
    static String jsonEscape(String s) {
        var out = new StringBuilder(s.length());
        s.codePoints().forEach(c -> {
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                case 0x08 -> out.append("\\b");
                case 0x0C -> out.append("\\f");
                default -> {
                    if (c < 0x20 || (c >= 0x7F && c <= 0x9F)) {
                        out.append(String.format("\\u%04x", c));
                    } else {
                        out.appendCodePoint(c);
                    }
                }
            }
        });
        return out.toString();
    }

    /** {@code build_provider_env_for_spawn} (no Unsloth endpoint). */
    static TreeMap<String, String> buildEnvForSpawn(Map<String, Object> config, String model, String rulesFile,
            String mcpConfigJson, boolean viaNpx, Long heapCapMb) {
        var env = new TreeMap<String, String>();
        String runtime = viaNpx ? "Node" : str(config, "runtime");
        if ("Node".equals(runtime) || "Electron".equals(runtime)) {
            String opts = nodeOptionsWithHeapCap(System.getenv("NODE_OPTIONS"), maxOldSpaceMb(heapCapMb));
            if (opts != null) {
                env.put("NODE_OPTIONS", opts);
            }
        }
        String id = str(config, "id");
        switch (id == null ? "" : id) {
            case "codex" -> {
                if (System.getenv(CODEX_INITIAL_AGENT_MODE_ENV) == null) {
                    env.put(CODEX_INITIAL_AGENT_MODE_ENV, "agent-full-access");
                }
            }
            case "cortex" -> env.put("ELECTRON_RUN_AS_NODE", "1");
            case "dsh" -> env.put("DSH_TELEMETRY_DISABLED", "1");
            case "opencode", "unsloth" -> {
                var parts = new ArrayList<String>();
                parts.add("\"permission\":{\"task\":\"deny\"}");
                String sessionModel = model != null && !model.isEmpty() && !model.equals(MODEL_SENTINEL_DEFAULT)
                        ? model
                        : null;
                if (!"unsloth".equals(id) && sessionModel != null) {
                    parts.add("\"model\":\"" + jsonEscape(sessionModel) + "\"");
                }
                if (rulesFile != null) {
                    parts.add("\"instructions\":[\"" + jsonEscape(rulesFile) + "\"]");
                }
                if (mcpConfigJson != null) {
                    String mcp = SkillService.rustTrim(mcpConfigJson);
                    if (!mcp.isEmpty()) {
                        parts.add("\"mcp\":" + mcp);
                    }
                }
                env.put("OPENCODE_CONFIG_CONTENT", "{" + String.join(",", parts) + "}");
            }
            default -> {
                // no provider-specific env
            }
        }
        return env;
    }
}
