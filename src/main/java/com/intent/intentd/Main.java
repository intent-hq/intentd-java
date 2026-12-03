package com.intent.intentd;

import com.intent.intentd.json.Json;
import com.intent.intentd.rpc.Router;
import com.intent.intentd.service.NoteService;
import com.intent.intentd.service.SystemService;
import com.intent.intentd.service.WorkspaceService;
import com.intent.intentd.store.Store;
import com.intent.intentd.transport.UdsClient;
import com.intent.intentd.transport.UdsServer;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

public final class Main {
    private static final String USAGE = """
            usage: intentd-java [--data-dir <dir>] <command>

            commands:
              serve                      run the daemon on <data-dir>/intentd.sock
              call <method> [<params>]   send one JSON-RPC request; params is a JSON object
              status                     same as: call system.status
              stop                       same as: call system.shutdown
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
            case "serve" -> serve(dataDir, socket);
            case "call" -> {
                if (i + 1 >= args.length) fail("call needs a method");
                String params = i + 2 < args.length ? args[i + 2] : "{}";
                System.exit(call(socket, args[i + 1], params));
            }
            case "status" -> System.exit(call(socket, "system.status", "{}"));
            case "stop" -> System.exit(call(socket, "system.shutdown", "{}"));
            case "version" -> System.out.println("intentd-java " + Version.DAEMON + " (protocol " + Version.PROTOCOL + ")");
            case "-h", "--help", "help" -> System.out.print(USAGE);
            default -> fail("unknown command: " + command + "\n\n" + USAGE);
        }
    }

    private static Path defaultDataDir() {
        String env = System.getenv("INTENTD_JAVA_DATA_DIR");
        if (env != null && !env.isBlank()) return Path.of(env);
        return Path.of(System.getProperty("user.home"), ".local", "share", "intentd-java");
    }

    private static void serve(Path dataDir, Path socket) throws Exception {
        var stopped = new CountDownLatch(1);
        var router = new Router();
        try (var store = new Store(dataDir.resolve("intentd.db"))) {
            var server = new UdsServer(socket, router);
            var workspaces = new WorkspaceService(store);
            workspaces.register(router);
            new NoteService(store, workspaces).register(router);
            new SystemService(store, server::clientCount, stopped::countDown).register(router);

            server.start();
            Runtime.getRuntime().addShutdownHook(new Thread(stopped::countDown));
            System.err.println("intentd-java " + Version.DAEMON + " listening on " + socket);
            stopped.await();
            server.close();
            System.err.println("intentd-java stopped");
        }
    }

    @SuppressWarnings("unchecked")
    private static int call(Path socket, String method, String paramsJson) {
        Object params;
        try {
            params = Json.parse(paramsJson);
        } catch (Json.ParseException e) {
            fail("params is not valid JSON: " + e.getMessage());
            return 2;
        }
        if (!(params instanceof Map<?, ?>)) fail("params must be a JSON object");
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

    private static void fail(String message) {
        System.err.println(message);
        System.exit(2);
    }
}
