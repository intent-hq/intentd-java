package dev.intentapp.intentd.service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.RepoConfigFile.SchemaException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * {@code repoConfig.*}: the workspace repository's {@code .intent/config.json}
 * (intentd {@code specialist_methods} and {@code repo_config}). The repo is
 * the worktree, else the repository path.
 */
public final class RepoConfigService {
    private final Store store;

    public RepoConfigService(Store store) {
        this.store = store;
    }

    public void register(Router router) {
        router.register("repoConfig.get", (p, c) -> Map.of("config", get(p)));
        router.register("repoConfig.save", (p, c) -> Map.of("config", save(p)));
        router.register("repoConfig.has", (p, c) -> Map.of("exists", has(p)));
        router.register("repoConfig.ensureDir", (p, c) -> ensureDir(p));
    }

    private static String requireWorkspaceId(Params p) {
        if (p.raw().get("workspaceId") instanceof String id && !id.isEmpty()) {
            return id;
        }
        throw RpcException.invalidParams("Missing required parameter: workspaceId");
    }

    /**
     * The workspace's repo, or null; {@code workspace_err} for a missing
     * workspace.
     */
    private Path repo(String id) {
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
        return GitService.worktreePath(w);
    }

    private Map<String, Object> get(Params p) {
        Path repo = repo(requireWorkspaceId(p));
        return repo == null ? new LinkedHashMap<>() : RepoConfigFile.read(repo);
    }

    private Map<String, Object> save(Params p) {
        String id = requireWorkspaceId(p);
        if (!p.raw().containsKey("config")) {
            throw RpcException.invalidParams("Missing required parameter: config");
        }
        if (!(p.raw().get("config") instanceof Map<?, ?> raw)) {
            throw RpcException.invalidParams("invalid config: expected a JSON object");
        }
        @SuppressWarnings("unchecked")
        var patch = (Map<String, Object>) raw;
        try {
            RepoConfigFile.normalize(patch);
        } catch (SchemaException e) {
            throw RpcException.invalidParams("invalid config: " + e.getMessage());
        }
        Path repo = repo(id);
        if (repo == null) {
            throw RpcException.internal("Cannot save repo config: workspace has no repository path");
        }
        return RepoConfigFile.merge(repo, patch);
    }

    private boolean has(Params p) {
        Path repo = repo(requireWorkspaceId(p));
        return repo != null && Files.exists(RepoConfigFile.file(repo));
    }

    private Map<String, Object> ensureDir(Params p) {
        Path repo = repo(requireWorkspaceId(p));
        if (repo == null) {
            throw RpcException.internal("Cannot ensure .intent directory: workspace has no repository path");
        }
        RepoConfigFile.ensureDir(repo);
        return Map.of("ok", true);
    }
}
