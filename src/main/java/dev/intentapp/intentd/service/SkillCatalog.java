package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import dev.intentapp.intentd.service.SkillService.Meta;

/**
 * The skills block of the system prompt from harness 3.10 on (intentd {@code
 * skill_catalog.rs}): skills whose {@code compatibility} names another agent
 * product, or whose MCP servers are not available, are hidden with a reason;
 * the rest are listed per root, with descriptions capped and, past the
 * block budget, later entries reduced to their names.
 */
final class SkillCatalog {
    private SkillCatalog() {}

    static final int DESCRIPTION_CAP = 250;
    static final int BLOCK_BUDGET = 4000;
    static final String WORKSPACE_MCP_SERVER = "workspace-mcp";

    enum McpServerState {
        ENABLED,
        DISABLED,
        USER_SERVERS_OFF
    }

    /**
     * {@code SkillEnvironment}: the names that mean "this agent", and the known
     * MCP servers (null: unknown).
     */
    record Environment(List<String> names, Map<String, McpServerState> mcpServers) {
        /** {@code SkillEnvironment::new}. */
        static Environment of(String providerId, Map<String, McpServerState> mcpServers) {
            var names = new ArrayList<String>();
            names.add("Intent");
            var provider = providerOrLegacyAlias(providerId);
            if (provider != null) {
                names.add((String) provider.get("displayName"));
                names.add((String) provider.get("shortName"));
                names.add((String) provider.get("id"));
            } else if (!providerId.isEmpty()) {
                names.add(providerId);
            }
            Map<String, McpServerState> servers = null;
            if (mcpServers != null) {
                servers = new TreeMap<>(mcpServers);
                servers.put(WORKSPACE_MCP_SERVER, McpServerState.ENABLED);
            }
            return new Environment(names, servers);
        }
    }

    /**
     * {@code intent_mcp_servers}: Intent's configured MCP servers by tool
     * prefix (the workspace server and servers without an endpoint left out);
     * a name enabled anywhere is enabled.
     */
    @SuppressWarnings("unchecked")
    static Map<String, McpServerState> intentMcpServers(boolean userServers, List<String> disabled, Map<String, Object> configs) {
        var servers = new TreeMap<String, McpServerState>();
        for (var e : configs.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> raw)) {
                continue;
            }
            var config = (Map<String, Object>) raw;
            String name = config.get("name") instanceof String n && !n.isEmpty()
                    ? n
                    : e.getKey();
            if (name.equals(WORKSPACE_MCP_SERVER) || !hasEndpoint(config)) {
                continue;
            }
            McpServerState state;
            if (!userServers) {
                state = McpServerState.USER_SERVERS_OFF;
            } else if (Boolean.TRUE.equals(config.get("enabled")) && !disabled.contains(e.getKey())) {
                state = McpServerState.ENABLED;
            } else {
                state = McpServerState.DISABLED;
            }
            String key = toolPrefixName(name);
            servers.putIfAbsent(key, state);
            if (state == McpServerState.ENABLED) {
                servers.put(key, state);
            }
        }
        return servers;
    }

    /** {@code has_endpoint}: a url for http / sse, else a command. */
    private static boolean hasEndpoint(Map<String, Object> config) {
        String field = "http".equals(config.get("transport")) || "sse".equals(config.get("transport"))
                ? "url"
                : "command";
        return config.get(field) instanceof String v && !v.isEmpty();
    }

    /** {@code find_provider_or_legacy_alias}. */
    static Map<String, Object> providerOrLegacyAlias(String id) {
        var p = ProviderService.provider(id);
        if (p != null) {
            return p;
        }
        int at = id.indexOf('@');
        if (at >= 0) {
            String base = id.substring(0, at);
            String rest = id.substring(at + 1);
            if (ProviderService.PROFILE_BASES.contains(base) && validProfileId(rest)) {
                return ProviderService.provider(base);
            }
        }
        if (List.of("default", "acp", "augment").contains(id)) {
            return ProviderService.PROVIDERS.getFirst();
        }
        return null;
    }

    private static boolean validProfileId(String id) {
        if (id.isEmpty() || id.length() > 32) {
            return false;
        }
        char first = id.charAt(0);
        if (!((first >= 'a' && first <= 'z')
                || (first >= '0' && first <= '9'))) {
            return false;
        }
        for (int i = 0; i < id.length(); i++) {
            char c = id.charAt(i);
            if (!((c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '-')) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code tool_prefix_name}: ASCII letters, digits, {@code _} and {@code -}
     * kept, the rest {@code _}.
     */
    static String toolPrefixName(String name) {
        var out = new StringBuilder();
        name.codePoints().forEach(c ->
                out.append(c < 128
                                && (Character.isLetterOrDigit(c) || c == '_' || c == '-')
                        ? (char) c
                        : '_'));
        return out.toString();
    }

    /** {@code HiddenSkill}. */
    record HiddenSkill(String name, String reason, String detail,
                       String fix) {}

    /** {@code SkillsBlock}. */
    record Block(String text, List<HiddenSkill> hidden) {}

    static final List<String> AGENT_PRODUCTS = List.of(
            "Intent",
            "Claude Code",
            "Claude desktop",
            "claude.ai",
            "Cowork",
            "Codex",
            "Cursor",
            "Augment",
            "Auggie",
            "OpenCode",
            "Droid",
            "Grok",
            "Gemini CLI",
            "Copilot",
            "Windsurf",
            "Cline",
            "Antigravity");

    /** {@code build}. */
    static Block build(List<Meta> skills, Environment environment) {
        var shown = new ArrayList<Meta>();
        var hidden = new ArrayList<HiddenSkill>();
        for (var skill : skills) {
            var reason = hiddenReason(skill, environment);
            if (reason != null) {
                hidden.add(reason);
            } else {
                shown.add(skill);
            }
        }
        return new Block(render(shown, BLOCK_BUDGET), hidden);
    }

    /**
     * {@code provider_names}: display and short names (3+ bytes) of every
     * provider but the mock.
     */
    private static List<String> providerNames() {
        var out = new ArrayList<String>();
        for (var p : ProviderService.PROVIDERS) {
            if ("mock".equals(p.get("id"))) {
                continue;
            }
            for (String key : List.of("displayName", "shortName")) {
                String n = (String) p.get(key);
                if (n != null && n.getBytes(StandardCharsets.UTF_8).length >= 3) {
                    out.add(n);
                }
            }
        }
        return out;
    }

    /** {@code hidden_reason}. */
    static HiddenSkill hiddenReason(Meta skill, Environment environment) {
        if (skill.compatibility() != null) {
            String compatibility = skill.compatibility();
            boolean namesProduct = false;
            for (String product : AGENT_PRODUCTS) {
                namesProduct |= names(compatibility, product);
            }
            for (String product : providerNames()) {
                namesProduct |= names(compatibility, product);
            }
            boolean namesOurs = environment.names()
                    .stream()
                    .anyMatch(ours -> names(compatibility, ours));
            if (namesProduct && !namesOurs) {
                return new HiddenSkill(skill.name(), "compatibility", "compatibility: " + capDescription(compatibility, 160),
                        "Runs only where its compatibility field says; use it there, or edit that field in " + skill.location());
            }
        }
        var servers = environment.mcpServers();
        if (servers == null) {
            return null;
        }
        var needed = skill.mcpServers();
        if (needed.isEmpty() || needed.stream().anyMatch(s -> servers.get(s) == McpServerState.ENABLED)) {
            return null;
        }
        var detail = new StringBuilder("needs ");
        for (int i = 0; i < needed.size(); i++) {
            if (i > 0) {
                detail.append(" or ");
            }
            detail.append("mcp__")
                  .append(needed.get(i))
                  .append("__");
        }
        String firstServer = null;
        McpServerState firstState = null;
        for (String s : needed) {
            if (servers.containsKey(s)) {
                firstServer = s;
                firstState = servers.get(s);
                break;
            }
        }
        String reason;
        String fix;
        if (firstState == McpServerState.USER_SERVERS_OFF) {
            reason = "mcp-server-disabled";
            fix = "Turn on user MCP servers in Intent's MCP settings";
        } else if (firstState != null) {
            reason = "mcp-server-disabled";
            fix = "Turn on the " + firstServer + " MCP server in Intent's MCP settings";
        } else {
            reason = "mcp-server-missing";
            fix = "Add the " + String.join(" or ", needed) + " MCP server in Intent's MCP settings";
        }
        return new HiddenSkill(skill.name(), reason, detail.toString(), fix);
    }

    /**
     * {@code names}: {@code product} appears in {@code text} as a whole word,
     * case-insensitively.
     */
    static boolean names(String text, String product) {
        String t = text.toLowerCase(Locale.ROOT);
        String p = product.toLowerCase(Locale.ROOT);
        if (p.isEmpty()) {
            return false;
        }
        int at = 0;
        while ((at = t.indexOf(p, at)) >= 0) {
            boolean before = at > 0 && SearchService.isAlphanumeric(t.codePointBefore(at));
            int after = at + p.length();
            boolean next = after < t.length() && SearchService.isAlphanumeric(t.codePointAt(after));
            if (!before && !next) {
                return true;
            }
            at += p.length();
        }
        return false;
    }

    /**
     * {@code cap_description}: whitespace collapsed; past {@code cap}
     * characters, cut at the last sentence end in the head (if past a third),
     * else at the last word with an ellipsis.
     */
    static String capDescription(String text, int cap) {
        text = String.join(" ", splitWhitespace(text));
        int[] cps = text.codePoints().toArray();
        if (cps.length <= cap) {
            return text;
        }
        int limit = text.offsetByCodePoints(0, cap);
        String head = text.substring(0, limit);
        int sentenceEnd = -1;
        for (int i = 0; i < head.length(); i++) {
            char c = head.charAt(i);
            if ((c == '.' || c == '!' || c == '?')
                    && text.startsWith(" ", i + 1)) {
                sentenceEnd = i + 1;
            }
        }
        if (sentenceEnd >= 0 && utf8Len(text, sentenceEnd) >= utf8Len(text, limit) / 3) {
            return text.substring(0, sentenceEnd);
        }
        int wordLimit = text.offsetByCodePoints(0, cap - 1);
        int cut = text.substring(0, wordLimit).lastIndexOf(' ');
        if (cut < 0) {
            cut = wordLimit;
        }
        String kept = text.substring(0, cut);
        int e = kept.length();
        while (e > 0 && ",;: ".indexOf(kept.charAt(e - 1)) >= 0) {
            e--;
        }
        return kept.substring(0, e) + "…";
    }

    private static int utf8Len(String s, int end) {
        return s.substring(0, end).getBytes(StandardCharsets.UTF_8).length;
    }

    private static List<String> splitWhitespace(String text) {
        var out = new ArrayList<String>();
        var word = new StringBuilder();
        text.codePoints().forEach(c -> {
            if (Plugins.rustWhitespace(c)) {
                if (!word.isEmpty()) {
                    out.add(word.toString());
                    word.setLength(0);
                }
            } else {
                word.appendCodePoint(c);
            }
        });
        if (!word.isEmpty()) {
            out.add(word.toString());
        }
        return out;
    }

    private static final class Entry {
        final Meta skill;
        final String root;
        final String relative;
        final String line;
        boolean namesOnly;

        Entry(Meta skill, String root, String relative,
              String line) {
            this.skill = skill;
            this.root = root;
            this.relative = relative;
            this.line = line;
        }
    }

    /**
     * Rust's {@code Path::parent} as text: the path without its last
     * component and trailing separators (doubled separators kept); "" for a
     * bare name, null for "" or the root.
     */
    static String rustParent(String path) {
        String t = path;
        while (t.length() > 1 && t.endsWith("/")) {
            t = t.substring(0, t.length() - 1);
        }
        if (t.isEmpty() || t.equals("/")) {
            return null;
        }
        int i = t.lastIndexOf('/');
        if (i < 0) {
            return "";
        }
        String head = t.substring(0, i);
        while (head.endsWith("/") && head.length() > 0) {
            head = head.substring(0, head.length() - 1);
        }
        return head.isEmpty() ? "/" : head;
    }

    private static Entry entry(Meta skill) {
        String location = skill.location();
        String directory = rustParent(location);
        String rootPath = directory == null ? null : rustParent(directory);
        String root = rootPath == null ? "" : rootPath;
        String relative = null;
        if (rootPath != null) {
            String prefix = rootPath.isEmpty()
                    ? ""
                    : rootPath.endsWith("/") ? rootPath : rootPath + "/";
            String rel = location.startsWith(prefix) ? location.substring(prefix.length()) : location;
            while (rel.startsWith("/") && !prefix.isEmpty()) {
                rel = rel.substring(1);
            }
            if (!rel.equals(skill.name() + "/SKILL.md")) {
                relative = rel;
            }
        }
        if (relative == null && root.isEmpty()) {
            relative = location;
        }
        var line = new StringBuilder("- ").append(escape(skill.name()));
        if (relative != null) {
            line.append(" (")
                .append(escape(relative))
                .append(")");
        }
        line.append(": ").append(escape(capDescription(skill.description(), DESCRIPTION_CAP)));
        if (skill.resourceDirectory() != null) {
            line.append(" [resources: ")
                .append(escape(skill.resourceDirectory()))
                .append("]");
        }
        return new Entry(skill, root, relative, line.toString());
    }

    static final String INTRO = "The following skills provide specialized instructions for specific tasks.\n" + "When a task matches a skill's description, read its SKILL.md with your file-read\n" + "tool before proceeding. Each skill is at <root>/<name>/SKILL.md unless a path is\n" + "shown; resolve its relative paths against that directory (or its listed resources)\n" + "and use absolute paths in tool calls.";

    /**
     * {@code render}: project skills first; names only from the end until the
     * block fits.
     */
    static String render(List<Meta> skills, int budget) {
        if (skills.isEmpty()) {
            return "";
        }
        var entries = new ArrayList<Entry>();
        for (var s : skills) {
            if ("project".equals(s.scope())) {
                entries.add(entry(s));
            }
        }
        for (var s : skills) {
            if (!"project".equals(s.scope())) {
                entries.add(entry(s));
            }
        }
        String text = layout(entries);
        for (int at = entries.size() - 1; at >= 0; at--) {
            if (text.codePointCount(0, text.length()) <= budget) {
                break;
            }
            entries.get(at).namesOnly = true;
            text = layout(entries);
        }
        return text;
    }

    private static String layout(List<Entry> entries) {
        var roots = new ArrayList<String>();
        for (var e : entries) {
            if (!roots.contains(e.root)) {
                roots.add(e.root);
            }
        }
        var out = new StringBuilder(INTRO).append('\n');
        for (String root : roots) {
            out.append("\n<available_skills root=\"")
               .append(escape(root))
               .append("\">\n");
            for (var e : entries) {
                if (e.root.equals(root) && !e.namesOnly) {
                    out.append(e.line).append('\n');
                }
            }
            var names = new ArrayList<String>();
            for (var e : entries) {
                if (e.root.equals(root) && e.namesOnly) {
                    names.add(e.relative != null ? escape(e.skill.name()) + " (" + escape(e.relative) + ")" : escape(e.skill.name()));
                }
            }
            if (!names.isEmpty()) {
                out.append("- Also (read SKILL.md for when to use): ")
                   .append(String.join(", ", names))
                   .append('\n');
            }
            out.append("</available_skills>\n");
        }
        return SkillService.rustTrimEnd(out.toString());
    }

    /** {@code escape_xml}. */
    static String escape(String text) {
        return text.replace("&", "&amp;")
                   .replace("<", "&lt;")
                   .replace(">", "&gt;")
                   .replace("\"", "&quot;");
    }

    /** {@code build_skills_catalog}: the skills block before harness 3.10. */
    static String buildV1(List<Meta> skills) {
        if (skills.isEmpty()) {
            return "";
        }
        var xml = new ArrayList<String>();
        boolean anyResource = false;
        for (var s : skills) {
            String resource = s.resourceDirectory() == null ? "" : "\n    <resource_directory>" + escape(s.resourceDirectory()) + "</resource_directory>";
            anyResource |= s.resourceDirectory() != null;
            xml.add("  <skill>\n    <name>"
                    + escape(s.name())
                    + "</name>\n    <description>"
                    + escape(s.description())
                    + "</description>\n    <location>"
                    + escape(s.location())
                    + "</location>"
                    + resource
                    + "\n  </skill>");
        }
        String intro = anyResource ? "When a skill references relative paths, use its resource_directory when listed;" : "When a skill references relative paths, resolve them against the skill's";
        String detail = anyResource ? "otherwise use the parent of SKILL.md. Use absolute paths in tool calls." : "directory (the parent of SKILL.md) and use absolute paths in tool calls.";
        return String.join(
                "\n",
                List.of("The following skills provide specialized instructions for specific tasks.", "When a task matches a skill's description, use your file-read tool to load", "the SKILL.md at the listed location before proceeding.",
                        intro, detail, "", "<available_skills>", String.join("\n", xml), "</available_skills>"));
    }
}
