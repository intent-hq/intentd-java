package dev.intentapp.intentd;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import dev.intentapp.intentd.config.Config;
import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.config.TokenStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.event.EventLogService;
import dev.intentapp.intentd.event.EventService;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.mcp.McpBridge;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.service.AgentLogs;
import dev.intentapp.intentd.service.AgentService;
import dev.intentapp.intentd.service.AgentTmp;
import dev.intentapp.intentd.service.AssetService;
import dev.intentapp.intentd.service.AttachmentService;
import dev.intentapp.intentd.service.Attachments;
import dev.intentapp.intentd.service.BackgroundJobs;
import dev.intentapp.intentd.service.BrowserTabs;
import dev.intentapp.intentd.service.ChatChannel;
import dev.intentapp.intentd.service.ClaudeAuthFlow;
import dev.intentapp.intentd.service.Clients;
import dev.intentapp.intentd.service.CommentService;
import dev.intentapp.intentd.service.CrossWorkspace;
import dev.intentapp.intentd.service.DaemonMode;
import dev.intentapp.intentd.service.DesktopControl;
import dev.intentapp.intentd.service.DraftService;
import dev.intentapp.intentd.service.EventRetention;
import dev.intentapp.intentd.service.EventSubscriptions;
import dev.intentapp.intentd.service.Executor;
import dev.intentapp.intentd.service.FileService;
import dev.intentapp.intentd.service.FileTracking;
import dev.intentapp.intentd.service.FileWatchers;
import dev.intentapp.intentd.service.GitCredential;
import dev.intentapp.intentd.service.GitService;
import dev.intentapp.intentd.service.HostExec;
import dev.intentapp.intentd.service.HostService;
import dev.intentapp.intentd.service.LinkTraffic;
import dev.intentapp.intentd.service.LiveChannels;
import dev.intentapp.intentd.service.McpElicitationService;
import dev.intentapp.intentd.service.McpEventsService;
import dev.intentapp.intentd.service.McpService;
import dev.intentapp.intentd.service.MediaService;
import dev.intentapp.intentd.service.ModelCatalog;
import dev.intentapp.intentd.service.NodeGitHelper;
import dev.intentapp.intentd.service.NoteService;
import dev.intentapp.intentd.service.PluginService;
import dev.intentapp.intentd.service.Presence;
import dev.intentapp.intentd.service.PrimitiveService;
import dev.intentapp.intentd.service.PrincipalService;
import dev.intentapp.intentd.service.ProviderService;
import dev.intentapp.intentd.service.PushRelay;
import dev.intentapp.intentd.service.RemoteAgents;
import dev.intentapp.intentd.service.RemoteMachines;
import dev.intentapp.intentd.service.RepoConfigService;
import dev.intentapp.intentd.service.RulesService;
import dev.intentapp.intentd.service.SavedHostsService;
import dev.intentapp.intentd.service.ScriptMonitors;
import dev.intentapp.intentd.service.ScriptService;
import dev.intentapp.intentd.service.SearchService;
import dev.intentapp.intentd.service.ServerService;
import dev.intentapp.intentd.service.SettingsService;
import dev.intentapp.intentd.service.SettingsService.Pin;
import dev.intentapp.intentd.service.SetupService;
import dev.intentapp.intentd.service.Sharing;
import dev.intentapp.intentd.service.SkillService;
import dev.intentapp.intentd.service.SpecialistService;
import dev.intentapp.intentd.service.StorageService;
import dev.intentapp.intentd.service.SuspendTracker;
import dev.intentapp.intentd.service.SystemService;
import dev.intentapp.intentd.service.TaskPush;
import dev.intentapp.intentd.service.TaskService;
import dev.intentapp.intentd.service.TaskWriteService;
import dev.intentapp.intentd.service.TerminalService;
import dev.intentapp.intentd.service.Workloads;
import dev.intentapp.intentd.service.WorkspaceService;
import dev.intentapp.intentd.service.WorkspaceStats;
import dev.intentapp.intentd.service.WorkspaceTransfer;
import dev.intentapp.intentd.store.DaemonLocks;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.tls.SelfSignedCert;
import dev.intentapp.intentd.transport.HostAddresses;
import dev.intentapp.intentd.transport.TailcatSupervisor;
import dev.intentapp.intentd.transport.UdsClient;
import dev.intentapp.intentd.transport.UdsServer;
import dev.intentapp.intentd.transport.WsServer;
import dev.intentapp.intentd.transport.WsServer.Options;
import dev.intentapp.intentd.transport.WssController;

public final class Main {
    private static final String USAGE =
            """
            usage: intentd-java [--data-dir <dir>] <command>

            commands:
              serve [--insecure]         run the daemon on <data-dir>/intentd.sock, plus WSS when
                                         server.wsApi.enabled is true (--insecure: plain ws, no auth)
              call <method> [<params>]   send one JSON-RPC request; params is a JSON object
              status                     same as: call system.status
              pair                       same as: call pairing.getInfo
              stop                       same as: call system.shutdown
              mcp-bridge --connect <addr> stdio proxy to an agent's workspace MCP server
              version                    print versions

            The data dir defaults to $INTENTD_JAVA_DATA_DIR, then ~/.local/share/intentd-java.
            """;

    private Main() {}

    public static void main(String[] args) throws Exception {
        Path dataDir = defaultDataDir();
        int i = 0;
        if (args.length >= 2 && args[0].equals("--data-dir")) {
            dataDir = Path.of(args[1]);
            i = 2;
        }
        if (i >= args.length) {
            System.err.print(USAGE);
            System.exit(2);
        }
        Path socket = dataDir.resolve("intentd.sock");
        String command = args[i];
        switch (command) {
            case "serve" -> serve(dataDir, socket, i + 1 < args.length && args[i + 1].equals("--insecure"));
            case "pair" -> System.exit(call(socket, "pairing.getInfo", "{}"));
            case "call" -> {
                if (i + 1 >= args.length) {
                    fail("call needs a method");
                }
                // intentd's form is `call <method> --params <json>`; a bare JSON argument works too.
                String params = i + 3 < args.length && args[i + 2].equals("--params")
                        ? args[i + 3]
                        : i + 2 < args.length && !args[i + 2].equals("--params")
                                ? args[i + 2]
                                : "{}";
                System.exit(call(socket, args[i + 1], params));
            }
            case "status" -> System.exit(call(socket, "system.status", "{}"));
            case "stop" -> System.exit(call(socket, "system.shutdown", "{}"));
            case "version" -> System.out.println("intentd-java " + Version.DAEMON + " (protocol " + Version.PROTOCOL + ")");
            case "plugin-exec" -> System.exit(pluginExec(Arrays.copyOfRange(args, i + 1, args.length)));
            case "git-remote-intent" -> System.exit(NodeGitHelper.run(Arrays.copyOfRange(args, i + 1, args.length)));
            case "git-credential" -> {
                if (i + 1 < args.length && args[i + 1].equals("--node")) {
                    // git-credential --node --socket <path> [--gitlab-root <root>] <op>
                    Path nodeSocket = null;
                    String gitlabRoot = null;
                    String op = "";
                    for (int k = i + 2; k < args.length; k++) {
                        if ("--socket".equals(args[k]) && k + 1 < args.length) {
                            nodeSocket = Path.of(args[++k]);
                        } else if ("--gitlab-root".equals(args[k]) && k + 1 < args.length) {
                            gitlabRoot = args[++k];
                        } else if (!args[k].startsWith("-")) {
                            op = args[k];
                        }
                    }
                    if (nodeSocket == null || op.isEmpty()) {
                        System.exit(0);
                    }
                    System.exit(GitCredential.runNodeHelper(op, nodeSocket, gitlabRoot));
                }
                System.exit(GitCredential.runHelper(i + 1 < args.length ? args[i + 1] : "", socket));
            }
            case "machines" -> System.exit(machinesCli(socket, Arrays.copyOfRange(args, i + 1, args.length)));
            case "mcp-bridge" -> {
                // stdio <-> TCP proxy to an agent's workspace MCP listener (token in INTENTD_MCP_BRIDGE_TOKEN).
                if (i + 2 >= args.length || !args[i + 1].equals("--connect")) {
                    fail("mcp-bridge needs --connect <addr>");
                }
                McpBridge.runStdioBridge(args[i + 2]);
                System.exit(0);
            }
            case "-h", "--help", "help" -> System.out.print(USAGE);
            default -> fail("unknown command: " + command + "\n\n" + USAGE);
        }
    }

    private static Path defaultDataDir() {
        String env = System.getenv("INTENTD_JAVA_DATA_DIR");
        if (env != null && !env.isBlank()) {
            return Path.of(env);
        }
        // intentd's INTENTD_DATA_DIR (a cloud sandbox's bootstrap scripts set it).
        String rustEnv = System.getenv("INTENTD_DATA_DIR");
        if (rustEnv != null && !rustEnv.isBlank()) {
            return Path.of(rustEnv);
        }
        return Path.of(System.getProperty("user.home"), ".local", "share", "intentd-java");
    }

    private static void serve(Path dataDir, Path socket, boolean insecureFlag) throws Exception {
        GitCredential.useDataDir(dataDir.toAbsolutePath());
        AgentLogs.useDataDir(dataDir.toAbsolutePath());
        boolean insecure = insecureFlag || "1".equals(System.getenv("INTENTD_INSECURE"));
        var stopped = new CountDownLatch(1);
        var router = new Router();
        // intentd's single-instance locks (§5.6), so intentd and intentd-java never share a live data dir or database.
        try {
            DaemonLocks.lockDataDir(dataDir);
            DaemonLocks.writePidFile(dataDir);
            DaemonLocks.lockDatabase(dataDir.resolve("intentd.db"));
        } catch (IOException e) {
            fail(e.getMessage());
        }
        try (var store = new Store(dataDir.resolve("intentd.db"))) {
            // One-time auto_vacuum activation (activate_incremental_vacuum), before any listener
            // serves; a failure is logged and the daemon runs without returning freed pages.
            try {
                long[] activated = store.activateIncrementalVacuum();
                if (activated != null) {
                    System.err.println("auto_vacuum activated: one-time VACUUM converted the database to incremental mode (pages "
                            + activated[0]
                            + " -> "
                            + activated[1]
                            + ", "
                            + activated[2]
                            + " ms)");
                }
            } catch (RuntimeException e) {
                System.err.println("auto_vacuum activation failed; continuing without incremental vacuum: " + e.getMessage());
            }
            var config = new Config(dataDir);
            var secrets = new SecretStore(dataDir);
            var tokens = new TokenStore(secrets);
            var cert = SelfSignedCert.loadOrCreate(dataDir, HostAddresses.availableIpv4());
            var wsOptions = new Options(insecure, Duration.ofMillis(envLong("INTENTD_HEARTBEAT_INTERVAL_MS", 30_000)),
                    Duration.ofMillis(envLong("INTENTD_HEARTBEAT_TIMEOUT_MS", 60_000)));
            var wss = new WssController(new WsServer(cert, tokens, router, wsOptions), config, portOverride());

            var uds = new UdsServer(socket, router);
            var events = new EventBus();
            events.persistTo(store);
            router.bindCaller(store::primaryPrincipalId);
            new EventService(events).register(router);
            var eventLog = new EventLogService(store);
            eventLog.register(router);
            var workspaces = new WorkspaceService(store, events);
            workspaces.register(router);
            var notes = new NoteService(store, workspaces, events);
            notes.register(router);
            // intentd's assets root: <data-dir>/assets.
            new AssetService(dataDir.resolve("assets")).register(router);
            var taskService = new TaskService(store, events);
            taskService.register(router);
            events.useNoteEventHook(new TaskPush(store, taskService));
            new TaskWriteService(store, events, notes).register(router);
            var comments = new CommentService(store, events, notes);
            comments.register(router);
            var primitives = new PrimitiveService(notes);
            primitives.register(router);
            new SearchService(store, events, workspaces).register(router);
            var git = new GitService(store);
            git.register(router);
            var files = new FileService(store, git, dataDir);
            files.register(router);
            var attachments = new AttachmentService(store, files, workspaces);
            attachments.register(router);
            var transfer = new WorkspaceTransfer(store, events, files, dataDir.resolve("assets"));
            transfer.register(router);
            var pty = new PtyHost();
            try {
                pty.persistIdsIn(dataDir);
            } catch (IOException e) {
                System.err.println("pty ids not persisted; a restart may reuse terminal ids: " + e.getMessage());
            }
            PtyHost.shared = pty;
            var terminals = new TerminalService(store, events, pty, files);
            terminals.register(router);
            workspaces.onRetire(terminals::killWorkspace);
            workspaces.onDelete(terminals::killWorkspace);
            // Every local agent gets a private temp folder under a per-daemon root; swept at startup.
            AgentTmp.init(dataDir);
            // The Assistant's provider children spawn in <data-dir>/chief-cwd, emptied at startup.
            AgentService.useChiefCwd(dataDir.resolve("chief-cwd"));
            var scripts = new ScriptService(store, events, files, pty, dataDir);
            scripts.register(router);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                scripts.stopAll();
                pty.killAll();
            }));
            workspaces.onRetire(scripts::closeWorkspace);
            workspaces.onDelete(ws -> {
                scripts.closeWorkspace(ws);
                scripts.deleteWorkspaceOutput(ws);
            });
            workspaces.onArchive(scripts::stopForArchive);
            workspaces.onUnarchive(ws -> Thread.ofVirtual().start(() -> scripts.startAutoStart(ws)));
            var setup = new SetupService(store, events, terminals, scripts);
            setup.register(router);
            workspaces.onCreated(setup::afterCreate);
            new RepoConfigService(store).register(router);
            var system = new SystemService(store, uds::clientCount, stopped::countDown, wss,
                    cert);
            system.register(router);
            var clients = new Clients(store, events);
            clients.register(router);
            clients.useFingerprint(cert::fingerprint);
            var browserTabs = new BrowserTabs(store, events, clients);
            browserTabs.register(router);
            system.useClients(clients, browserTabs);
            system.useDataDir(dataDir);
            var presence = new Presence(store, events);
            presence.register(router);
            browserTabs.usePresence(presence);
            system.usePresence(presence);
            var desktop = new DesktopControl(store, events, clients);
            desktop.useBrowserTabs(browserTabs);
            desktop.register(router);
            eventLog.useDesktopEpoch(c -> {
                var conn = clients.desktopConnection(c);
                return conn == null ? null : conn.epoch();
            });
            workspaces.onArchive(desktop::terminateWorkspace);
            workspaces.onRetire(desktop::terminateWorkspace);
            workspaces.onDelete(ws -> desktop.forget(ws, null));
            var server = new ServerService(config, tokens, cert, wss);
            server.register(router);
            var pins = new LinkedHashMap<String, Pin>();
            Integer pinnedPort = portOverride();
            if (pinnedPort != null && pinnedPort != 0) {
                pins.put(Config.WS_PORT, new Pin((long) pinnedPort, "INTENTD_TCP_PORT"));
            }
            var settings = new SettingsService(config, secrets, store, events, pins);
            DaemonMode.init(settings.effective("daemon.mode"));
            // Workload memory containment (intent-hq/intent#9809): before the first workload spawns.
            Workloads.init(settings.effective("agents.workloadMemoryMaxMb") instanceof Number wmm ? wmm.longValue() : null, dataDir);
            settings.onServerChanges(server::check, server::apply);
            settings.register(router);
            workspaces.useSettings(settings);
            new RulesService(store, settings).register(router);
            // Disk monitoring and prioritized cleanup (storage.*, intentd fe875285d).
            var storage = new StorageService(store, events, settings, workspaces, scripts, dataDir);
            storage.register(router);
            storage.startMonitor();
            var providers = new ProviderService(dataDir, secrets, events);
            settings.onReferenceCheck(changes -> providers.validateSettingsReferences(changes, settings.effective("model.providerDefaults"), settings.effective("providers.fastMode")));
            providers.useSettings(settings);
            providers.cleanupPending();
            providers.migrateRemoteChoices();
            providers.register(router);
            var authFlow = new ClaudeAuthFlow(events, providers);
            authFlow.register(router);
            var specialists = new SpecialistService(store);
            specialists.useSettings(settings);
            providers.useSpecialists(specialists);
            specialists.register(router);
            specialists.startWatcher(events);
            var skillService = new SkillService(store, events);
            skillService.register(router);
            skillService.startWatcher();
            var agents = new AgentService(store, events);
            agents.useSettings(settings);
            agents.useNotes(notes);
            agents.useComments(comments);
            agents.useGit(git);
            agents.useSpecialists(specialists);
            new HostService(settings, providers).register(router);
            var models = new ModelCatalog(dataDir.resolve(ModelCatalog.CACHE_FILE), settings);
            models.register(router);
            agents.useModels(models);
            agents.usePty(pty);
            agents.useSetup(setup);
            agents.register(router);
            var eventSubs = new EventSubscriptions(store, events, agents);
            eventSubs.register(router);
            var liveChannels = new LiveChannels(events, workspaces, agents);
            liveChannels.register(router);
            new ChatChannel(events, agents).register(router);
            agents.useSubscriptions(eventSubs);
            eventSubs.healOnStartup();
            agents.startWatches();
            agents.startInterrupted(router);
            new CrossWorkspace(store).register(router);
            new WorkspaceStats(store).register(router);
            var hostExec = new HostExec(store);
            hostExec.register(router);
            Runtime.getRuntime().addShutdownHook(new Thread(hostExec.registerStreams(router, events)));
            agents.useHostExec(hostExec);
            agents.useBrowserTabs(browserTabs);
            desktop.useAgents(agents);
            desktop.recover();
            agents.usePrimitives(primitives);
            var scriptMonitors = new ScriptMonitors(store, events, agents, router);
            scriptMonitors.register(router);
            scripts.useMonitors(scriptMonitors);
            agents.useScriptMonitors(scriptMonitors);
            agents.useScripts(scripts);
            scriptMonitors.start();
            Runtime.getRuntime().addShutdownHook(new Thread(scriptMonitors::close));
            new DraftService(store, events).register(router);
            var principalService = new PrincipalService(store);
            principalService.register(router);
            server.usePrincipals(principalService);
            var sharing = new Sharing(store, events, settings, secrets, cert, wss);
            sharing.register(router);
            liveChannels.useVisibility(sharing::sees);
            agents.useFileTracking(new FileTracking(store, events, agents), router);
            agents.useUsageStats(router);
            agents.useAcceptChanges(secrets, router);
            agents.useHostMethods(settings, secrets, router);
            new PushRelay(store, secrets, settings, workspaces, agents)
                    .usePresence(presence)
                    .register(router, events);
            new FileWatchers(store, events).start();
            new EventRetention(store, settings).start();
            agents.startMemorySampler();
            // Host suspend/wake detection (wakeResume.*): sleep-induced turn failures enroll for resume, and
            // each wake resumes them and restarts the Tailcat sidecar (a thawed process keeps stale state).
            if (!Boolean.FALSE.equals(settings.effective("wakeResume.enabled"))) {
                long threshold = settings.effective("wakeResume.thresholdSeconds") instanceof Number n ? n.longValue() : 10;
                var tracker = SuspendTracker.start(threshold);
                agents.useSuspendTracker(tracker);
                tracker.onResume(len -> wss.recycleTunnel());
            }
            agents.startIdleReaper();
            // Workspaces-root disk fields of system.status, from a 30 s sampler (root resolved at boot).
            system.useWorkspacesRoot(workspaces.provisioningParent());
            var executor = new Executor(store, agents, settings, cert, wss);
            executor.useDataDir(dataDir.toAbsolutePath());
            executor.register(router);
            system.useStatusExtras(m -> {
                agents.memoryStatus(m);
                var waits = executor.runnerWaits();
                if (waits != null) {
                    m.put("runnerWaits", waits);
                }
            });
            var remoteMachines = new RemoteMachines(store, events, secrets, executor);
            remoteMachines.register(router);
            var savedHosts = new SavedHostsService(store, events, secrets, cert::fingerprint);
            savedHosts.register(router);
            var remoteAgents = new RemoteAgents(store, events, secrets, remoteMachines, workspaces, agents);
            remoteAgents.useCloudMachines(router);
            remoteMachines.useTransfer(remoteAgents, savedHosts);
            workspaces.useInitialAgents(agents.initialAgents());
            var linkTraffic = new LinkTraffic();
            linkTraffic.register(router, events);
            executor.useTraffic(linkTraffic);
            remoteAgents.useScripts(scripts);
            remoteAgents.useSetup(setup::remoteSetup);
            remoteAgents.useWarm(ws -> RemoteAgents.warmCommand(store, settings, ws));
            remoteAgents.useTraffic(linkTraffic);
            RemoteAgents.configureGitHooks(dataDir);
            WorkspaceMcpServer.remoteMachinesCapability = true;
            agents.useGitHub(settings, secrets, workspaces::cacheReadParent, router);
            agents.useArchiveSweeps(workspaces);
            agents.useApps(dataDir, providers, attachments, router);
            transfer.useAgents(agents, workspaces, setup, router);
            agents.useCompleteOnce(router);
            agents.useSessionImport(router);
            agents.useDiscussions(router);
            var hooks = agents.startHooks();
            hooks.register(router);
            workspaces.onArchive(hooks::cancelWorkspaceHooks);
            workspaces.onDelete(hooks::abortWorkspaceTasks);
            workspaces.onArchive(agents::clearWorkspaceSecrets);
            // Private agent temp folders (agent_tmp.rs): archive removes them, unarchive keeps a held one.
            workspaces.onArchive(ws -> AgentTmp.archiveWorkspace(store, ws));
            workspaces.onUnarchive(ws -> AgentTmp.unarchiveWorkspace(store, ws));
            workspaces.onDelete(agents::clearWorkspaceSecrets);
            workspaces.onRetire(agents::clearWorkspaceSecrets);
            Runtime.getRuntime().addShutdownHook(new Thread(hooks::close));
            Runtime.getRuntime().addShutdownHook(new Thread(agents::shutdown));
            var backgroundJobs = BackgroundJobs.start(store, workspaces, hooks, agents, eventSubs);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    backgroundJobs.close();
                } catch (Exception ignored) {
                }
            }));
            var mcp = new McpService(secrets, store, events);
            agents.useMcp(mcp);
            mcp.useSettings(settings);
            mcp.register(router);
            var mcpEvents = new McpEventsService(store, events, mcp, agents);
            mcp.useEvents(mcpEvents);
            mcpEvents.register(router);
            workspaces.onRetire(mcpEvents::cancelWorkspace);
            workspaces.onDelete(mcpEvents::cancelWorkspace);
            mcpEvents.start();
            Runtime.getRuntime().addShutdownHook(new Thread(mcpEvents::close));
            var mcpElicitation = new McpElicitationService(events);
            mcp.useElicitation(mcpElicitation);
            mcpElicitation.register(router);
            workspaces.onRetire(mcpElicitation::cancelForWorkspace);
            workspaces.onDelete(mcpElicitation::cancelForWorkspace);
            Runtime.getRuntime().addShutdownHook(new Thread(mcpElicitation::shutdown));
            var plugins = new PluginService();
            plugins.onChange(mcp::syncPluginServers);
            plugins.register(router);
            Runtime.getRuntime().addShutdownHook(new Thread(mcp::shutdown));
            git.use(settings, events);
            scripts.useSettings(settings);
            scripts.restoreAtBoot();
            scripts.startOutputSweep();
            workspaces.startRepoCacheUpkeep();
            // An orchestrator runs the workspace's file, git and search calls on its home (nodeProtocol 19).
            remoteAgents.routeHomes(router);
            var media = new MediaService(store, files, dataDir.resolve("assets"), tokens,
                    wss.server());
            media.useSharing(sharing);
            media.useRemoteAgents(remoteAgents);
            Attachments.useRemoteAgents(remoteAgents);
            media.register(router);
            wss.server().useMediaEndpoint(media);
            uds.useMediaEndpoint(media);

            if (insecure) {
                System.err.println("WARNING: insecure mode: WSS serves plain ws:// with TLS and bearer auth disabled");
            }
            var tunnel = new TailcatSupervisor(TailcatSupervisor.resolveBin(), dataDir.resolve("tunnel"));
            wss.useTunnel(tunnel);
            Sharing.useTunnelRoute(wss::tcAddress);
            if (config.wsEnabled()) {
                try {
                    wss.start();
                } catch (IOException e) {
                    System.err.println("cannot start the WSS listener: " + e.getMessage());
                    System.exit(1);
                }
                if (Boolean.TRUE.equals(config.get("server.tunnel.enabled"))) {
                    try {
                        System.err.println("tailcat tunnel serving at " + wss.startTunnel());
                    } catch (IOException | IllegalArgumentException e) {
                        System.err.println("Tailcat startup failed; configured route unavailable: " + e.getMessage());
                    }
                }
            }
            Thread.ofVirtual()
                    .name("tailcat-leftovers")
                    .start(tunnel::stopLeftovers);
            uds.start();
            mcp.startBackground();
            Runtime.getRuntime().addShutdownHook(new Thread(stopped::countDown));
            System.err.println("intentd-java "
                    + Version.DAEMON
                    + " listening on "
                    + socket
                    + (wss.isRunning() ? " and "
                            + (insecure ? "ws" : "wss")
                            + " port "
                            + wss.server().port()
                            : ""));
            stopped.await();
            wss.stop();
            uds.close();
            // Before the store closes: supervisors persist their final state.
            mcp.shutdown();
            agents.shutdown();
            scripts.stopAll();
            pty.killAll();
            System.err.println("intentd-java stopped");
        }
    }

    /**
     * {@code plugin-exec --cwd <dir> -- <command> <args…>}: start an Agent
     * Plugins stdio MCP server in its working directory with inherited stdio
     * and env (intentd execs it; Java runs it as a child and returns its code).
     */
    static int pluginExec(String[] rest) {
        String cwd = null;
        int k = 0;
        while (k < rest.length && !rest[k].equals("--")) {
            if (rest[k].equals("--cwd") && k + 1 < rest.length) {
                cwd = rest[k + 1];
                k += 2;
            } else if (rest[k].startsWith("--cwd=")) {
                cwd = rest[k].substring(6);
                k++;
            } else {
                System.err.println("plugin-exec: unexpected argument " + rest[k]);
                return 2;
            }
        }
        if (cwd == null) {
            System.err.println("plugin-exec: missing --cwd");
            return 2;
        }
        if (k >= rest.length - 1) {
            System.err.println("plugin-exec: missing command");
            return 2;
        }
        var command = Arrays.asList(rest).subList(k + 1, rest.length);
        try {
            Process p = new ProcessBuilder(command)
                    .directory(new File(cwd))
                    .inheritIO()
                    .start();
            Runtime.getRuntime().addShutdownHook(new Thread(p::destroy));
            return p.waitFor();
        } catch (IOException e) {
            System.err.println("plugin-exec: cannot start " + command.get(0) + ": " + e.getMessage());
            return 127;
        } catch (InterruptedException e) {
            return 1;
        }
    }

    private static Integer portOverride() {
        String raw = System.getenv("INTENTD_TCP_PORT");
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            int port = Integer.parseInt(raw.strip());
            if (port < 0 || port > 65535) {
                throw new NumberFormatException();
            }
            return port;
        } catch (NumberFormatException e) {
            fail("INTENTD_TCP_PORT must be a port number: " + raw);
            return null;
        }
    }

    private static long envLong(String name, long fallback) {
        String raw = System.getenv(name);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        return Long.parseLong(raw.strip());
    }

    @SuppressWarnings("unchecked")
    private static int call(Path socket, String method, String paramsJson) {
        Object params;
        try {
            params = Json.parse(paramsJson);
        } catch (ParseException e) {
            fail("params is not valid JSON: " + e.getMessage());
            return 2;
        }
        if (!(params instanceof Map<?, ?>)) {
            fail("params must be a JSON object");
        }
        try {
            Map<String, Object> response = UdsClient.call(socket, method, (Map<String, Object>) params);
            if (response.containsKey("error")) {
                System.err.println(Json.write(response.get("error")));
                return 1;
            }
            System.out.println(Json.write(response.get("result")));
            return 0;
        } catch (IOException e) {
            System.err.println("cannot reach daemon at " + socket + ": " + e.getMessage());
            return 3;
        }
    }

    private static int machinesCli(Path socket, String[] subArgs) {
        if (subArgs.length == 0 || "-h".equals(subArgs[0]) || "--help".equals(subArgs[0])) {
            System.out.println("Usage: intentd-java machines <list|export|import> [options]");
            return 0;
        }
        return switch (subArgs[0]) {
            case "list" -> call(socket, "remoteMachines.list", "{}");
            case "export" -> {
                var params = new LinkedHashMap<String, Object>();
                for (int k = 1; k < subArgs.length; k++) {
                    if ("--no-invites".equals(subArgs[k])) {
                        params.put("includeInvites", false);
                    } else if ("--target-id".equals(subArgs[k]) && k + 1 < subArgs.length) {
                        params.put("targetBackendId", subArgs[++k]);
                    } else if ("--target-name".equals(subArgs[k]) && k + 1 < subArgs.length) {
                        params.put("targetBackendName", subArgs[++k]);
                    }
                }
                yield call(socket, "remoteMachines.transferExport", Json.write(params));
            }
            case "import" -> {
                try {
                    String payload = subArgs.length > 1 && !"-".equals(subArgs[1])
                            ? Files.readString(Path.of(subArgs[1]))
                            : new String(System.in.readAllBytes(), StandardCharsets.UTF_8);
                    yield call(socket, "remoteMachines.transferImport", payload);
                } catch (IOException e) {
                    System.err.println("failed to read import payload: " + e.getMessage());
                    yield 2;
                }
            }
            default -> {
                System.err.println("unknown machines subcommand: " + subArgs[0]);
                yield 2;
            }
        };
    }

    private static void fail(String message) {
        System.err.println(message);
        System.exit(2);
    }
}
