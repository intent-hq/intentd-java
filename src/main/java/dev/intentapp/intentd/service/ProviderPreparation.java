package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.InstalledCli.Cli;
import dev.intentapp.intentd.service.InstalledCli.Runtime;

/**
 * {@code host.prepareProviderAdapters} ({@code provider_preparation.rs}):
 * best-effort onboarding warm-up of the npm cache for the pinned Claude Code,
 * Codex and pi adapters, behind two permits and independent of the reply;
 * no ACP or sign-in work. A failure or timeout backs off for a minute.
 * Port differences: the cache is warmed with {@code npx --package <pkg> --
 * node -e 0} (intentd runs its own metadata reader and keeps a receipt of the
 * prepared files); a real launch does not cancel a running warm-up.
 */
final class ProviderPreparation {
    static final List<String> PROVIDERS = List.of("claude-code", "codex", "pi");
    static final long BACKOFF_NANOS = 60_000_000_000L;
    static final long DOWNLOAD_TIMEOUT_SECONDS = 120;

    private final Set<String> pending = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> completed = new ConcurrentHashMap<>();
    private final Semaphore slots = new Semaphore(2);

    void register(Router router) {
        router.register(
                "host.prepareProviderAdapters",
                (p, c) -> {
                    Map<String, Object> params = p.raw();
                    boolean valid = params.size() == 1
                            && params.get("providerIds") instanceof List<?> ids
                            && ids.size() <= 32
                            && ids.stream().allMatch(id -> id instanceof String s && !s.isEmpty() && s.getBytes(StandardCharsets.UTF_8).length <= 64);
                    if (!valid) {
                        throw new RpcException(-32602, "Expected only providerIds: at most 32 non-empty strings of at most 64 bytes", Map.of("code", "invalid-params"));
                    }
                    for (Object id : (List<?>) params.get("providerIds")) {
                        enqueue((String) id);
                    }
                    return Map.of("accepted", true);
                });
    }

    private void enqueue(String id) {
        if (!PROVIDERS.contains(id) || !pending.add(id)) {
            return;
        }
        Thread.ofVirtual()
                .name("provider-preparation")
                .start(() -> {
                    try {
                        slots.acquire();
                        try {
                            Long at = completed.get(id);
                            if (at != null && System.nanoTime() - at < BACKOFF_NANOS) {
                                return;
                            }
                            List<String> argv = job(id);
                            if (argv != null) {
                                run(argv);
                                completed.put(id, System.nanoTime());
                            }
                        } finally {
                            slots.release();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        pending.remove(id);
                    }
                });
    }

    /** {@code select}: eligible providers with their CLI and npx in place. */
    static List<String> job(String id) {
        Map<String, Object> cfg = ProviderService.provider(id);
        if (cfg == null || !(cfg.get("npxOnlyPackage") instanceof String pkg) || ModelCatalog.gatedReason(id) != null) {
            return null;
        }
        if (id.equals("pi")) {
            if (ProviderDiscovery.findProviderBinary("pi", "pi", null) == null) {
                return null;
            }
        } else {
            var cli = id.equals("codex") ? Cli.CODEX : Cli.CLAUDE;
            if (Runtime.resolve(cli) == null) {
                return null;
            }
        }
        Path npx = id.equals("codex") ? ProviderDiscovery.findCodexNpx() : ProviderDiscovery.findNpx();
        if (npx == null || ModelCatalog.staleNpxReason(npx) != null) {
            return null;
        }
        var argv = new ArrayList<String>();
        argv.add(npx.toString());
        argv.add(AdapterProbe.NPX_NO_WORKSPACES_ARG);
        argv.addAll(List.of("--yes", "--package", pkg, "--", "node", "-e",
                "0"));
        return argv;
    }

    private static void run(List<String> argv) {
        Path dir = null;
        try {
            dir = Files.createTempDirectory("intentd-npx-prepare-");
            var pb = new ProcessBuilder(argv).directory(dir.toFile());
            pb.environment().remove("XPC_FLAGS");
            pb.redirectInput(Redirect.from(new File("/dev/null")));
            pb.redirectOutput(Redirect.DISCARD);
            pb.redirectError(Redirect.DISCARD);
            Process p = pb.start();
            if (!p.waitFor(DOWNLOAD_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                McpService.reapProcess(p);
            }
        } catch (IOException e) {
            // Best effort: a normal launch still prepares the adapter.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (dir != null) {
                AdapterProbe.deleteTree(dir);
            }
        }
    }
}
