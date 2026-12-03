package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * {@code rules.*} (PROTOCOL §5.21), ported from intentd's {@code rules.rs}:
 * user-rule overrides in the {@code endUserRules} setting, plus the live
 * workspace rule files as read-only entries. Prompt assembly comes with the
 * agents.
 */
public final class RulesService {
    static final String KEY = "endUserRules";

    /**
     * The FE editor's {@code MAX_RULES_LENGTH}, in JavaScript (UTF-16)
     * characters.
     */
    static final int MAX_CONTENT_LEN = 50_000;

    private final Store store;
    private final SettingsService settings;

    public RulesService(Store store, SettingsService settings) {
        this.store = store;
        this.settings = settings;
    }

    public void register(Router router) {
        router.register("rules.list", (p, c) -> list(p));
        router.register("rules.get", (p, c) -> get(p));
        router.register("rules.update", (p, c) -> update(p));
    }

    /** {@code read_overrides}: the stored object, else empty. */
    Map<String, Object> overrides() {
        String raw = store.tx(db -> store.getSetting(db, KEY)).orElse(null);
        if (raw != null) {
            try {
                if (Json.parse(raw) instanceof Map<?, ?> m) {
                    @SuppressWarnings("unchecked")
                    var map = (Map<String, Object>) m;
                    return map;
                }
            } catch (ParseException e) {
                // Tolerant, as intentd.
            }
        }
        return new LinkedHashMap<>();
    }

    /**
     * {@code ft_worktree}: the workspace's worktree (else repository path), or
     * null.
     */
    private Path worktree(String workspaceId) {
        return store.tx(db -> store.findWorkspace(db, workspaceId))
                    .map(GitService::worktreePath)
                    .orElse(null);
    }

    private static boolean enabled(Map<?, ?> cfg) {
        return !(cfg.get("enabled") instanceof Boolean b) || b;
    }

    private static String content(Map<?, ?> cfg) {
        return cfg.get("content") instanceof String s ? s : "";
    }

    private static long updatedAt(Map<?, ?> cfg) {
        return cfg.get("updatedAt") instanceof Long l ? l : 0L;
    }

    record RuleFile(String source, String path, String content,
                    long updatedAt) {}

    private static RuleFile ruleFile(Path abs, String source) {
        try {
            String content = StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(Files.readAllBytes(abs)))
                    .toString();
            long mtime;
            try {
                mtime = Files.getLastModifiedTime(abs).toMillis();
            } catch (IOException e) {
                mtime = 0;
            }
            return new RuleFile(source, abs.toString(), content, mtime);
        } catch (CharacterCodingException e) {
            return null;
        } catch (IOException e) {
            return null;
        }
    }

    /**
     * {@code list_workspace_rule_files}: CLAUDE.md, AGENTS.md,
     * .intent/guidelines.md, .augment/guidelines.md, then the {@code .md}
     * files of .intent/rules/ and .augment/rules/ (sorted); unreadable or
     * non-UTF-8 files are skipped.
     */
    static List<RuleFile> workspaceRuleFiles(Path root) {
        var out = new ArrayList<RuleFile>();
        for (String rel : List.of("CLAUDE.md", "AGENTS.md", ".intent/guidelines.md", ".augment/guidelines.md")) {
            RuleFile f = ruleFile(root.resolve(rel), rel);
            if (f != null) {
                out.add(f);
            }
        }
        for (String dir : List.of(".intent/rules", ".augment/rules")) {
            List<String> names;
            try (Stream<Path> s = Files.list(root.resolve(dir))) {
                names = s.map(p -> p.getFileName().toString())
                         .filter(n -> n.endsWith(".md") && n.lastIndexOf('.') > 0)
                         .sorted(GitService::byteCompare)
                         .toList();
            } catch (IOException e) {
                continue;
            }
            for (String name : names) {
                RuleFile f = ruleFile(root.resolve(dir).resolve(name),
                        dir + "/" + name);
                if (f != null) {
                    out.add(f);
                }
            }
        }
        return out;
    }

    /** {@code RulesService::list}: the rule set (unpaged). */
    Map<String, Object> ruleSet(String workspaceId, Path root) {
        var entries = new ArrayList<Object>();
        for (var e : overrides().entrySet()) {
            Map<?, ?> cfg = e.getValue() instanceof Map<?, ?> m ? m : Map.of();
            String content = content(cfg);
            if (SetContentRules.trimUnicode(content).isEmpty()) {
                continue;
            }
            var row = new LinkedHashMap<String, Object>();
            row.put("ruleType", e.getKey());
            row.put("source", "user-override");
            row.put("content", content);
            row.put("enabled", enabled(cfg));
            row.put("updatedAt", updatedAt(cfg));
            row.put("editable", true);
            entries.add(row);
        }
        if (root != null) {
            for (RuleFile f : workspaceRuleFiles(root)) {
                var row = new LinkedHashMap<String, Object>();
                row.put("ruleType", "workspace");
                row.put("source", f.source());
                row.put("path", f.path());
                row.put("content", f.content());
                row.put("enabled", true);
                row.put("updatedAt", f.updatedAt());
                row.put("editable", false);
                entries.add(row);
            }
        }
        var set = new LinkedHashMap<String, Object>();
        if (workspaceId != null) {
            set.put("workspaceId", workspaceId);
        }
        set.put("rules", entries);
        return set;
    }

    /**
     * {@code page_rules_list}: one page of {@code rules.rules}, plus {@code
     * nextToken}.
     */
    private Map<String, Object> page(Map<String, Object> set, Map<String, Object> params) {
        String scope = "rules.list:" + (set.get("workspaceId") instanceof String ws ? ws : "global");
        @SuppressWarnings("unchecked")
        var rows = (List<Object>) set.get("rules");
        set.put("rules", List.of());
        var envelope = new LinkedHashMap<String, Object>();
        envelope.put("rules", set);
        envelope.put("nextToken", "x".repeat(128));
        var page = CatalogPage.pageRows(rows, params, scope, CatalogPage.rowBudget(envelope),
                row -> CatalogPage.omitBody(row, "content"));
        set.put("rules", page.rows());
        var out = new LinkedHashMap<String, Object>();
        out.put("rules", set);
        out.put("nextToken", page.nextToken());
        return out;
    }

    private Map<String, Object> list(Params p) {
        String ws = p.raw().get("workspaceId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        return page(ruleSet(ws, ws == null ? null : worktree(ws)), p.raw());
    }

    private Map<String, Object> get(Params p) {
        GitService.requireWorkspace(p);
        String ruleType = GitService.requireStr(p, "ruleType");
        var out = new LinkedHashMap<String, Object>();
        if (overrides().get(ruleType) instanceof Object v) {
            Map<?, ?> cfg = v instanceof Map<?, ?> m ? m : Map.of();
            out.put("enabled", enabled(cfg));
            out.put("content", content(cfg));
            out.put("updatedAt", updatedAt(cfg));
        } else {
            out.put("enabled", false);
            out.put("content", "");
            out.put("updatedAt", 0L);
        }
        return out;
    }

    /**
     * {@code rules.update}: upsert one override ({@code enabled} defaults to
     * the prior flag, else true), publish {@code settings:changed}, and
     * return the rule set. intentd measures the 50,000 cap in UTF-8 bytes
     * although its message and the editor count characters; the port counts
     * UTF-16 units like the editor.
     */
    private synchronized Map<String, Object> update(Params p) {
        String ws = GitService.requireWorkspace(p);
        String ruleType = GitService.requireStr(p, "ruleType");
        String content = GitService.requireStr(p, "content");
        Boolean enabled = p.raw().get("enabled") instanceof Boolean b ? b : null;
        if (SetContentRules.trimUnicode(ruleType).isEmpty()) {
            throw RpcException.invalidParams("ruleType must not be empty");
        }
        if (content.length() > MAX_CONTENT_LEN) {
            throw RpcException.invalidParams("rule content exceeds " + MAX_CONTENT_LEN + " characters");
        }
        var overrides = overrides();
        if (enabled == null) {
            enabled = overrides.get(ruleType) instanceof Map<?, ?> prior && prior.get("enabled") instanceof Boolean b
                    ? b
                    : true;
        }
        var cfg = new LinkedHashMap<String, Object>();
        cfg.put("enabled", enabled);
        cfg.put("content", content);
        cfg.put("updatedAt", System.currentTimeMillis());
        overrides.put(ruleType, cfg);
        String raw = Json.write(overrides);
        store.tx(db -> {
            store.setSetting(db, KEY, raw);
            return null;
        });
        var set = Map.<String, Object>of("rules", ruleSet(ws, worktree(ws)));
        var change = new LinkedHashMap<String, Object>();
        change.put("path", KEY);
        change.put("value", overrides);
        settings.publishExternalChange(change);
        return set;
    }
}
