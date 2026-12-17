package dev.intentapp.intentd.service;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ProcessBuilder.Redirect;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.transport.NodeSocket;
import dev.intentapp.intentd.transport.NodeSocket.Message;

/**
 * Agent refs over git (node-link.md "Agent refs over git"): each {@code
 * /node/git} binary message is {@code [kind u8][session u32 BE][payload]};
 * the machine OPENs {@code git-upload-pack} or {@code git-receive-pack} for
 * one agent remote {@code intent://ws/<ws>/agents/<agent>}; the backend runs
 * the service in the workspace repository with every ref outside the
 * agent's prefix hidden, no ambient {@code GIT_*} environment, no hooks but
 * its own {@code update} hook (which allows only {@code head}, {@code wip}
 * and create-only {@code unapplied/<sha>}), at most 8 sessions.
 *
 * <p>On the machine, git reaches a session through the {@code
 * git-remote-intent} connect helper (a script that runs this binary's
 * {@code git-remote-intent} subcommand), which relays over the local socket
 * named in {@code INTENT_NODE_GIT_SOCKET}.
 */
final class NodeGit {
    static final int OPEN = 1;
    static final int ACCEPT = 2;
    static final int DATA = 3;
    static final int EOF = 4;
    static final int CLOSE = 5;
    static final int CHUNK = 64 * 1024;
    static final int MAX_SESSIONS = 8;
    static final long MAX_RECEIVE_BYTES = 1L << 30;
    static final String SOCKET_ENV = "INTENT_NODE_GIT_SOCKET";
    static final String PREFIX_ENV = "INTENT_NODE_GIT_PREFIX";

    static final String UPDATE_HOOK =
            """
            #!/bin/sh
            ref="$1"
            old="$2"
            new="$3"
            refuse() {
              echo "intent: $ref: $1" >&2
              exit 1
            }
            prefix="$INTENT_NODE_GIT_PREFIX"
            case "$prefix" in
            refs/intent/ws/*/) ;;
            *) refuse "no session prefix" ;;
            esac
            case "$ref" in
            "$prefix"*) name="${ref#"$prefix"}" ;;
            *) refuse "not this session's ref" ;;
            esac
            # A moved home's last push (node-link.md "Home final stop"): only its create-only orphaned refs.
            if [ -n "$INTENT_NODE_GIT_ORPHANED" ]; then
              case "$name" in
              "orphaned/$INTENT_NODE_GIT_ORPHANED/head"|"orphaned/$INTENT_NODE_GIT_ORPHANED/wip")
                case "$old" in
                *[!0]*) refuse "is create-only" ;;
                esac
                exit 0
                ;;
              *) refuse "a moved home pushes only its orphaned refs" ;;
              esac
            fi
            case "$name" in
            head)
              # A home's head accepts a rewrite only with its pin at home/rewritten/<old sha> (nodeProtocol 19).
              case "$prefix" in
              */home/)
                case "$old" in
                *[!0]*)
                  case "$new" in
                  *[!0]*)
                    if ! git merge-base --is-ancestor "$old" "$new" 2>/dev/null; then
                      git update-ref "${prefix}rewritten/$old" "$old" "" || refuse "could not pin the rewritten head"
                    fi
                    ;;
                  esac
                  ;;
                esac
                ;;
              esac
              exit 0
              ;;
            wip)
              exit 0
              ;;
            unapplied/*)
              sha="${name#unapplied/}"
              case "$sha" in
              ''|*[!0-9a-f]*) refuse "not a full lowercase commit id" ;;
              esac
              if [ "${#sha}" != 40 ] && [ "${#sha}" != 64 ]; then
                refuse "not a full lowercase commit id"
              fi
              [ "$sha" = "$new" ] || refuse "must be named by its commit"
              if [ "$old" != "$new" ]; then
                case "$old" in
                *[!0]*) refuse "is create-only" ;;
                esac
              fi
              exit 0
              ;;
            *) refuse "not a ref a node may push" ;;
            esac
            """;

    private NodeGit() {}

    static byte[] encode(int kind, int session, byte[] payload) {
        var b = ByteBuffer.allocate(5 + payload.length);
        b.put((byte) kind)
         .putInt(session)
         .put(payload);
        return b.array();
    }

    static byte[] close(String error) {
        var m = new LinkedHashMap<String, Object>();
        if (error != null) {
            m.put("error", error);
        }
        return Json.write(m).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * An agent remote: {@code intent://ws/<ws>/agents/<agent>} (no modules on
     * protocol 7).
     */
    record Remote(String workspaceId, String agentId, String moduleKey,
                  boolean forge, boolean home) {
        Remote(String workspaceId, String agentId) {
            this(workspaceId, agentId, null, false, false);
        }

        Remote(String workspaceId, String agentId, String moduleKey) {
            this(workspaceId, agentId, moduleKey, false, false);
        }

        Remote(String workspaceId, String agentId, String moduleKey,
               boolean forge) {
            this(workspaceId, agentId, moduleKey, forge, false);
        }

        /**
         * A workspace home's remote (nodeProtocol 19): {@code agentId} holds
         * the homeId.
         */
        static Remote home(String workspaceId, String homeId, String moduleKey) {
            return new Remote(workspaceId, homeId, moduleKey, false, true);
        }

        static Remote parse(String url) {
            if (!url.startsWith("intent://ws/")) {
                return null;
            }
            String rest = url.substring("intent://ws/".length());
            int homes = rest.indexOf("/homes/");
            if (homes > 0 && rest.indexOf("/agents/") < 0) {
                // intent://ws/<ws>/homes/<homeId>[/modules/<moduleKey>]
                String ws = rest.substring(0, homes);
                String id = rest.substring(homes + "/homes/".length());
                String module = null;
                int m = id.indexOf("/modules/");
                if (m >= 0) {
                    module = id.substring(m + "/modules/".length());
                    id = id.substring(0, m);
                    if (!valid(module)) {
                        return null;
                    }
                }
                return valid(ws) && valid(id)
                        ? home(ws, id, module)
                        : null;
            }
            int at = rest.indexOf("/agents/");
            if (at <= 0) {
                return null;
            }
            String ws = rest.substring(0, at);
            String agent = rest.substring(at + "/agents/".length());
            String module = null;
            boolean forge = false;
            if (agent.endsWith("/forge")) {
                // A sub-agent's forge remote (nodeProtocol 17): no suffix after it.
                forge = true;
                agent = agent.substring(0, agent.length() - "/forge".length());
            }
            int m = forge ? -1 : agent.indexOf("/modules/");
            if (m >= 0) {
                module = agent.substring(m + "/modules/".length());
                agent = agent.substring(0, m);
                if (!valid(module)) {
                    return null;
                }
            }
            if (!valid(ws) || !valid(agent)) {
                return null;
            }
            return new Remote(ws, agent, module, forge);
        }

        static boolean valid(String id) {
            return !id.isEmpty() && id.length() <= 128 && id.chars().allMatch(ch ->
                    ch < 128
                            && (Character.isLetterOrDigit(ch) || ch == '-' || ch == '_'));
        }

        String url() {
            if (home) {
                return "intent://ws/"
                        + workspaceId
                        + "/homes/"
                        + agentId
                        + (moduleKey == null ? "" : "/modules/" + moduleKey);
            }
            return "intent://ws/"
                    + workspaceId
                    + "/agents/"
                    + agentId
                    + (moduleKey == null ? "" : "/modules/" + moduleKey)
                    + (forge ? "/forge" : "");
        }

        String prefix() {
            if (home) {
                return "refs/intent/ws/" + workspaceId + "/home/";
            }
            return "refs/intent/ws/" + workspaceId + "/agents/" + agentId + "/";
        }
    }

    // ---- backend: serve the machine's sessions --------------------------------------------------------

    /**
     * The backend's authority over sessions: the workspace repository, or a
     * {@code node-git-*} code.
     */
    interface Access {
        /** The repository path; throws {@link Refused} with a code. */
        Path repository(Remote remote, String service) throws Refused;

        /** A push landed (head / wip moved). */
        default void received(Remote remote) {}

        /**
         * A moved home's last push: the {@code home/orphaned/<this>/} directory
         * it may create, else null.
         */
        default String orphaned(Remote remote) {
            return null;
        }

        /**
         * A forge OPEN (nodeProtocol 17): the refreshed workspace repository and
         * the ACCEPT warning, or a {@code node-git-*} refusal.
         */
        default ForgeOpen forge(Remote remote, String service) throws Refused {
            throw new Refused("node-git-invalid");
        }
    }

    /** A forge session's repository and its ACCEPT warning (null: none). */
    record ForgeOpen(Path repository, String warning) {}

    /** The git namespace of the backend's GitHub refs. */
    static final String FORGE_NAMESPACE = "intent-forge";

    /**
     * A forge session: upload-pack in the {@code intent-forge} namespace, only
     * its refs.
     */
    static List<String> forgeCommand(Path repository) {
        var argv = new ArrayList<String>(List.of("git"));
        for (String c : List.of("uploadpack.allowTipSHA1InWant=false", "uploadpack.allowReachableSHA1InWant=false",
                "uploadpack.allowAnySHA1InWant=false", "core.hooksPath=/dev/null")) {
            argv.add("-c");
            argv.add(c);
        }
        argv.add("upload-pack");
        argv.add(repository.toString());
        return argv;
    }

    static final class Refused extends Exception {
        final String code;

        Refused(String code) {
            super(code, null, false, false);
            this.code = code;
        }
    }

    static Path hooksDir;

    /**
     * {@code configure_receive_hooks}: the backend's {@code update} hook under
     * {@code <data>/node-git-hooks}.
     */
    static synchronized void configureHooks(Path dataDir) throws IOException {
        Path dir = dataDir.resolve("node-git-hooks");
        Files.createDirectories(dir);
        Path hook = dir.resolve("update");
        Path staged = Files.createTempFile(dir, "update", ".tmp");
        Files.writeString(staged, UPDATE_HOOK);
        Files.setPosixFilePermissions(staged, PosixFilePermissions.fromString("rwx------"));
        Files.move(staged, hook, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        hooksDir = dir;
    }

    static List<String> command(String service, Path repository, Remote remote) throws Refused {
        var argv = new ArrayList<String>(List.of("git"));
        for (String c : List.of(
                "transfer.hideRefs=refs/",
                "transfer.hideRefs=HEAD",
                "transfer.hideRefs=!" + remote.prefix(),
                "uploadpack.allowTipSHA1InWant=false",
                "uploadpack.allowReachableSHA1InWant=false",
                "uploadpack.allowAnySHA1InWant=false",
                "receive.fsckObjects=true",
                "receive.maxInputSize=" + MAX_RECEIVE_BYTES,
                "receive.autogc=false",
                "receive.advertisePushOptions=false",
                "receive.denyNonFastForwards=false",
                "receive.denyDeletes=false")) {
            argv.add("-c");
            argv.add(c);
        }
        if (remote.home()) {
            // A home's session also reads every agent's refs of its own workspace (nodeProtocol 19).
            argv.add("-c");
            argv.add("transfer.hideRefs=!refs/intent/ws/" + remote.workspaceId() + "/agents/");
        }
        argv.add("-c");
        if (service.equals("git-receive-pack")) {
            Path dir = hooksDir;
            if (dir == null || !Files.isExecutable(dir.resolve("update"))) {
                throw new Refused("node-git-failed");
            }
            argv.add("core.hooksPath=" + dir);
        } else {
            argv.add("core.hooksPath=/dev/null");
        }
        argv.add(service.substring("git-".length()));
        argv.add(repository.toString());
        return argv;
    }

    /** {@code serve_git}: answer one machine's sessions until the connection ends. */
    static void serve(NodeSocket socket, Access access) {
        var slots = new Semaphore(MAX_SESSIONS);
        var sessions = new ConcurrentHashMap<Integer, Process>();
        Object sendLock = new Object();
        try {
            while (true) {
                Message m = socket.read();
                if (m == null || m.opcode() != NodeSocket.OP_BINARY || m.data().length < 5) {
                    break;
                }
                var b = ByteBuffer.wrap(m.data());
                int kind = b.get() & 0xFF;
                int id = b.getInt();
                byte[] payload = Arrays.copyOfRange(m.data(), 5, m.data().length);
                switch (kind) {
                    case OPEN -> {
                        if (sessions.containsKey(id)) {
                            return;
                        }
                        if (!slots.tryAcquire()) {
                            send(socket, sendLock, encode(CLOSE, id, close("node-git-busy")));
                            continue;
                        }
                        String error = null;
                        Process p = null;
                        String service = null;
                        Remote remote = null;
                        try {
                            Object open = Json.parse(new String(payload, StandardCharsets.UTF_8));
                            if (!(open instanceof Map<?, ?> o)
                                    || o.size() != 2
                                    || !(o.get("service") instanceof String s)
                                    || !(o.get("url") instanceof String u)
                                    || !List.of("git-upload-pack", "git-receive-pack").contains(s)
                                    || (remote = Remote.parse(u)) == null) {
                                throw new Refused("node-git-invalid");
                            }
                            service = s;
                            if (remote.forge()) {
                                // A refresh from GitHub may take up to 30 s: off the read loop.
                                String fs = s;
                                Remote fr = remote;
                                Thread.ofVirtual().start(() -> openForge(socket, sendLock, access, sessions, slots, id,
                                        fs, fr));
                                continue;
                            }
                            Path repo = access.repository(remote, s);
                            var pb = new ProcessBuilder(command(s, repo, remote));
                            GitCli.applyEnhancedGitPath(pb);
                            pb.environment()
                              .keySet()
                              .removeIf(k -> k.startsWith("GIT_"));
                            pb.environment().put("GIT_CONFIG_NOSYSTEM", "1");
                            pb.environment().put("GIT_CONFIG_GLOBAL", "/dev/null");
                            pb.environment().put("GIT_TERMINAL_PROMPT", "0");
                            if (s.equals("git-receive-pack")) {
                                pb.environment().put(PREFIX_ENV, remote.prefix());
                                String orphaned = access.orphaned(remote);
                                if (orphaned != null) {
                                    pb.environment().put("INTENT_NODE_GIT_ORPHANED", orphaned);
                                }
                            }
                            pb.redirectError(Redirect.DISCARD);
                            p = pb.start();
                        } catch (Refused r) {
                            error = r.code;
                        } catch (IOException | RuntimeException e) {
                            error = "node-git-failed";
                        }
                        if (error != null) {
                            slots.release();
                            send(socket, sendLock, encode(CLOSE, id, close(error)));
                            continue;
                        }
                        sessions.put(id, p);
                        send(socket, sendLock, encode(ACCEPT, id, new byte[0]));
                        Process fp = p;
                        boolean receive = service.equals("git-receive-pack");
                        Remote fr = remote;
                        Thread.ofVirtual().start(() -> {
                            String result = null;
                            try (InputStream out = fp.getInputStream()) {
                                byte[] buf = new byte[CHUNK];
                                int n;
                                while ((n = out.read(buf)) > 0) {
                                    send(socket, sendLock, encode(DATA, id, Arrays.copyOf(buf, n)));
                                }
                                result = fp.waitFor() == 0 ? null : "node-git-failed";
                                if (receive) {
                                    access.received(fr);
                                }
                            } catch (IOException e) {
                                result = "node-git-unavailable";
                            } catch (InterruptedException e) {
                                result = "node-git-failed";
                            } finally {
                                sessions.remove(id);
                                slots.release();
                                try {
                                    send(socket, sendLock, encode(CLOSE, id, close(result)));
                                } catch (IOException ignored) {
                                    // The link is gone.
                                }
                            }
                        });
                    }
                    case DATA -> {
                        var p = sessions.get(id);
                        if (p != null) {
                            try {
                                p.getOutputStream().write(payload);
                                p.getOutputStream().flush();
                            } catch (IOException ignored) {
                                // The service ended.
                            }
                        }
                    }
                    case EOF -> {
                        var p = sessions.get(id);
                        if (p != null) {
                            try {
                                p.getOutputStream().close();
                            } catch (IOException ignored) {
                                // Already closed.
                            }
                        }
                    }
                    case CLOSE -> {
                        var p = sessions.remove(id);
                        if (p != null) {
                            try {
                                p.getOutputStream().close();
                            } catch (IOException ignored) {
                                // Already closed.
                            }
                        }
                    }
                    default -> {
                        return;
                    }
                }
            }
        } catch (IOException e) {
            // The connection ended.
        } finally {
            for (var p : sessions.values()) {
                try {
                    p.getOutputStream().close();
                } catch (IOException ignored) {
                    // Already closed.
                }
            }
            socket.close(1000, "");
        }
    }

    private static void send(NodeSocket socket, Object lock, byte[] frame) throws IOException {
        synchronized (lock) {
            socket.sendBinary(frame);
        }
    }

    // ---- machine: open sessions on the backend's connection ------------------------------------------

    /**
     * A forge OPEN: refresh, then upload-pack in the namespace, with any
     * warning on the ACCEPT.
     */
    private static void openForge(
            NodeSocket socket,
            Object sendLock,
            Access access,
            Map<Integer, Process> sessions,
            Semaphore slots,
            int id,
            String service,
            Remote remote) {
        Process p;
        String warning;
        try {
            if (service.equals("git-receive-pack")) {
                throw new Refused("node-git-push-refused");
            }
            var open = access.forge(remote, service);
            warning = open.warning();
            var pb = new ProcessBuilder(forgeCommand(open.repository()));
            GitCli.applyEnhancedGitPath(pb);
            pb.environment()
              .keySet()
              .removeIf(k -> k.startsWith("GIT_"));
            pb.environment().put("GIT_CONFIG_NOSYSTEM", "1");
            pb.environment().put("GIT_CONFIG_GLOBAL", "/dev/null");
            pb.environment().put("GIT_TERMINAL_PROMPT", "0");
            pb.environment().put("GIT_NAMESPACE", FORGE_NAMESPACE);
            pb.redirectError(Redirect.DISCARD);
            p = pb.start();
        } catch (Refused r) {
            slots.release();
            try {
                send(socket, sendLock, encode(CLOSE, id, close(r.code)));
            } catch (IOException ignored) {
                // The link is gone.
            }
            return;
        } catch (IOException | RuntimeException e) {
            slots.release();
            try {
                send(socket, sendLock, encode(CLOSE, id, close("node-git-failed")));
            } catch (IOException ignored) {
                // The link is gone.
            }
            return;
        }
        sessions.put(id, p);
        try {
            byte[] payload = warning == null ? new byte[0] : Json.write(Map.of("warning", warning)).getBytes(StandardCharsets.UTF_8);
            send(socket, sendLock, encode(ACCEPT, id, payload));
        } catch (IOException e) {
            p.destroyForcibly();
            sessions.remove(id);
            slots.release();
            return;
        }
        String result = null;
        try (InputStream out = p.getInputStream()) {
            byte[] buf = new byte[CHUNK];
            int n;
            while ((n = out.read(buf)) > 0) {
                send(socket, sendLock, encode(DATA, id, Arrays.copyOf(buf, n)));
            }
            result = p.waitFor() == 0 ? null : "node-git-failed";
        } catch (IOException e) {
            result = "node-git-unavailable";
        } catch (InterruptedException e) {
            result = "node-git-failed";
        } finally {
            sessions.remove(id);
            slots.release();
            try {
                send(socket, sendLock, encode(CLOSE, id, close(result)));
            } catch (IOException ignored) {
                // The link is gone.
            }
        }
    }

    /** The machine's sessions over one credential's current git connection. */
    static final class Sessions {
        private volatile NodeSocket socket;
        private final AtomicInteger next = new AtomicInteger(1);
        private final Map<Integer, LinkedBlockingQueue<byte[]>> inbox = new ConcurrentHashMap<>();
        private final Object sendLock = new Object();

        /**
         * At most 2 forge sessions at a time, so pushes of head and wip keep
         * room (nodeProtocol 17).
         */
        private final Semaphore forgeSlots = new Semaphore(2);

        /** Takes over a new git connection (the older one is closed). */
        void attach(NodeSocket s) {
            var old = socket;
            socket = s;
            if (old != null) {
                old.close(1001, "binding replaced");
            }
            Thread.ofVirtual().start(() -> {
                try {
                    while (true) {
                        Message m = s.read();
                        if (m == null || m.data().length < 5) {
                            break;
                        }
                        var b = ByteBuffer.wrap(m.data());
                        b.get();
                        int id = b.getInt();
                        var q = inbox.get(id);
                        if (q != null) {
                            q.offer(m.data());
                        }
                    }
                } catch (IOException e) {
                    // Closed.
                } finally {
                    for (var q : inbox.values()) {
                        q.offer(new byte[0]);
                    }
                }
            });
        }

        boolean connected() {
            var s = socket;
            return s != null && !s.isClosed();
        }

        /**
         * Relays one helper connection: OPEN, wait for ACCEPT, then copy both
         * ways. Returns null on success, else the CLOSE error code.
         */
        String relay(String service, String url, InputStream in,
                     OutputStream out)
                throws IOException {
            var s = socket;
            if (s == null || s.isClosed()) {
                return "node-git-unavailable";
            }
            var parsed = Remote.parse(url);
            boolean forge = parsed != null && parsed.forge();
            if (forge) {
                try {
                    if (!forgeSlots.tryAcquire(30, TimeUnit.SECONDS)) {
                        return "node-git-busy";
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return "node-git-unavailable";
                }
            }
            int id = next.getAndIncrement();
            var q = new LinkedBlockingQueue<byte[]>();
            inbox.put(id, q);
            try {
                var open = new LinkedHashMap<String, Object>();
                open.put("service", service);
                open.put("url", url);
                synchronized (sendLock) {
                    s.sendBinary(encode(OPEN, id,
                            Json.write(open).getBytes(StandardCharsets.UTF_8)));
                }
                byte[] first = q.poll(60, TimeUnit.SECONDS);
                if (first == null || first.length == 0) {
                    return "node-git-unavailable";
                }
                if (first[0] == CLOSE) {
                    return closeCode(first);
                }
                if (first[0] != ACCEPT) {
                    return "node-git-invalid";
                }
                if (first.length > 5) {
                    // Only a forge ACCEPT may carry { warning? }; any other payload ends the session.
                    String warning = null;
                    boolean payloadOk = forge;
                    try {
                        if (Json.parse(new String(first, 5, first.length - 5, StandardCharsets.UTF_8)) instanceof Map<?, ?> m
                                && m.keySet()
                                    .stream()
                                    .allMatch("warning"::equals)
                                && (m.get("warning") == null || m.get("warning") instanceof String)) {
                            warning = (String) m.get("warning");
                        } else {
                            payloadOk = false;
                        }
                    } catch (RuntimeException e) {
                        payloadOk = false;
                    }
                    if (!payloadOk) {
                        synchronized (sendLock) {
                            s.sendBinary(encode(CLOSE, id, close("node-git-invalid")));
                        }
                        return "node-git-invalid";
                    }
                    if (warning != null) {
                        out.write(("~" + warning + "\n").getBytes(StandardCharsets.UTF_8));
                    }
                }
                out.write('\n');
                out.flush();
                Thread pump = Thread.ofVirtual().start(() -> {
                    byte[] buf = new byte[CHUNK];
                    try {
                        int n;
                        while ((n = in.read(buf)) > 0) {
                            synchronized (sendLock) {
                                s.sendBinary(encode(DATA, id, Arrays.copyOf(buf, n)));
                            }
                        }
                        synchronized (sendLock) {
                            s.sendBinary(encode(EOF, id, new byte[0]));
                        }
                    } catch (IOException ignored) {
                        // The session ended.
                    }
                });
                while (true) {
                    byte[] f = q.poll(10, TimeUnit.MINUTES);
                    if (f == null || f.length == 0) {
                        pump.interrupt();
                        return "node-git-unavailable";
                    }
                    if (f[0] == DATA) {
                        out.write(f, 5, f.length - 5);
                        out.flush();
                    } else if (f[0] == CLOSE) {
                        // After the ACCEPT, git sees the end of the stream; the code is not relayed.
                        return null;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return "node-git-unavailable";
            } finally {
                inbox.remove(id);
                if (forge) {
                    forgeSlots.release();
                }
            }
        }

        static String closeCode(byte[] frame) {
            try {
                if (Json.parse(new String(frame, 5, frame.length - 5, StandardCharsets.UTF_8)) instanceof Map<?, ?> m && m.get("error") instanceof String e) {
                    return e;
                }
            } catch (RuntimeException ignored) {
                // An empty close.
            }
            return null;
        }
    }

    /**
     * The machine's helper socket: each connection sends one line {@code
     * <service> <url>} and then speaks git's protocol, relayed through
     * {@code sessions(url)}.
     */
    static void serveHelpers(Path socketPath, Function<String, Sessions> sessions) throws IOException {
        serveHelpers(socketPath, sessions, host -> null);
    }

    /**
     * One sub-agent's own helper socket (nodeProtocol 17): it opens only that
     * agent's forge remote; another forge remote is {@code node-git-denied},
     * anything else {@code node-git-invalid}. Closed by the returned handle.
     */
    static Closeable serveForgeHelpers(Path socketPath, Sessions sessions, String allowedUrl) throws IOException {
        Files.deleteIfExists(socketPath);
        var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
        server.bind(UnixDomainSocketAddress.of(socketPath));
        Files.setPosixFilePermissions(socketPath, PosixFilePermissions.fromString("rw-------"));
        Thread.ofVirtual()
                .name("node-git-forge-helper")
                .start(() -> {
                    while (server.isOpen()) {
                        SocketChannel ch;
                        try {
                            ch = server.accept();
                        } catch (IOException e) {
                            return;
                        }
                        Thread.ofVirtual().start(() -> {
                            try (ch) {
                                InputStream in = Channels.newInputStream(ch);
                                OutputStream out = Channels.newOutputStream(ch);
                                var line = new StringBuilder();
                                int c;
                                while ((c = in.read()) >= 0
                                        && c != '\n'
                                        && line.length() < 4096) {
                                    line.append((char) c);
                                }
                                String[] parts = line.toString().split(" ", 2);
                                Remote remote = parts.length == 2 ? Remote.parse(parts[1]) : null;
                                String error;
                                if (remote == null || !remote.forge() || !List.of("git-upload-pack", "git-receive-pack").contains(parts[0])) {
                                    error = "node-git-invalid";
                                } else if (!parts[1].equals(allowedUrl)) {
                                    error = "node-git-denied";
                                } else {
                                    error = sessions.relay(parts[0], parts[1], in, out);
                                }
                                if (error != null) {
                                    out.write(("!" + error + "\n").getBytes(StandardCharsets.UTF_8));
                                }
                            } catch (IOException ignored) {
                                // The helper went away.
                            }
                        });
                    }
                });
        return () -> {
            server.close();
            Files.deleteIfExists(socketPath);
        };
    }

    /**
     * The request line of {@code git-credential --node}: the token for {@code
     * <host>} follows.
     */
    static final String CREDENTIAL_REQUEST = "credential";

    /**
     * {@link #serveHelpers(Path, Function)}, also answering {@code credential
     * <host>} from {@code credential}: byte 0, the token and a newline, or
     * byte 1 and an error code line (nodeProtocol 15).
     */
    static void serveHelpers(Path socketPath, Function<String, Sessions> sessions, Function<String, String> credential) throws IOException {
        Files.deleteIfExists(socketPath);
        var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
        server.bind(UnixDomainSocketAddress.of(socketPath));
        Files.setPosixFilePermissions(socketPath, PosixFilePermissions.fromString("rw-------"));
        Thread.ofVirtual()
                .name("node-git-helpers")
                .start(() -> {
                    while (server.isOpen()) {
                        SocketChannel ch;
                        try {
                            ch = server.accept();
                        } catch (IOException e) {
                            return;
                        }
                        Thread.ofVirtual().start(() -> {
                            try (ch) {
                                InputStream in = Channels.newInputStream(ch);
                                OutputStream out = Channels.newOutputStream(ch);
                                var line = new StringBuilder();
                                int c;
                                while ((c = in.read()) >= 0 && c != '\n') {
                                    line.append((char) c);
                                }
                                String[] parts = line.toString().split(" ", 2);
                                if (parts.length == 2 && parts[0].equals(CREDENTIAL_REQUEST)) {
                                    String token = credential.apply(parts[1]);
                                    out.write(token == null ? ("\u0001node-git-unavailable\n").getBytes(StandardCharsets.UTF_8) : ("\u0000" + token + "\n").getBytes(StandardCharsets.UTF_8));
                                    out.flush();
                                    return;
                                }
                                Remote remote = parts.length == 2 ? Remote.parse(parts[1]) : null;
                                Sessions s = remote == null ? null : sessions.apply(parts[1]);
                                String error = s == null ? "node-git-invalid" : s.relay(parts[0], parts[1], in, out);
                                if (error != null) {
                                    out.write(("!" + error + "\n").getBytes(StandardCharsets.UTF_8));
                                }
                            } catch (IOException ignored) {
                                // The helper went away.
                            }
                        });
                    }
                });
    }

    /**
     * {@code git-remote-intent <remote> <url>}: git's connect helper. It
     * answers {@code capabilities} with {@code connect}, and on {@code
     * connect <service>} relays stdin / stdout through the machine's helper
     * socket.
     */
    static int runRemoteHelper(String[] args) {
        if (args.length < 2) {
            System.err.println("usage: git-remote-intent <remote> <url>");
            return 2;
        }
        String url = args[1];
        String socketPath = System.getenv(SOCKET_ENV);
        try {
            var in = System.in;
            var out = System.out;
            while (true) {
                var line = new StringBuilder();
                int c;
                while ((c = in.read()) >= 0 && c != '\n') {
                    line.append((char) c);
                }
                if (c < 0 && line.isEmpty()) {
                    return 0;
                }
                String cmd = line.toString();
                if (cmd.equals("capabilities")) {
                    out.print("connect\n\n");
                    out.flush();
                } else if (cmd.startsWith("connect ")) {
                    if (socketPath == null) {
                        System.err.println("intent: " + SOCKET_ENV + " is not set");
                        return 128;
                    }
                    try (var ch = SocketChannel.open(UnixDomainSocketAddress.of(socketPath))) {
                        OutputStream sock = Channels.newOutputStream(ch);
                        InputStream sockIn = Channels.newInputStream(ch);
                        sock.write((cmd.substring("connect ".length()) + " " + url + "\n").getBytes(StandardCharsets.UTF_8));
                        sock.flush();
                        boolean forge = url.endsWith("/forge");
                        int first = sockIn.read();
                        while (first == '~') {
                            // A forge ACCEPT's warning (nodeProtocol 17).
                            while ((first = sockIn.read()) >= 0 && first != '\n') {
                                // the warning code
                            }
                            System.err.println("warning: could not refresh from GitHub; showing the last fetched refs");
                            first = sockIn.read();
                        }
                        if (first != '\n') {
                            var err = new StringBuilder();
                            int d;
                            while ((d = sockIn.read()) >= 0 && d != '\n') {
                                err.append((char) d);
                            }
                            String code = err.toString();
                            if (forge && code.equals("node-git-push-refused")) {
                                System.err.println("error: sub-agents hand work back through intent1; ask your parent to push");
                            } else if (forge && code.equals("node-git-unavailable")) {
                                System.err.println("error: could not fetch from GitHub through intent1: the backend is not reachable or has nothing to serve for this repository");
                            } else {
                                System.err.println("intent: " + code);
                            }
                            return 128;
                        }
                        out.print("\n");
                        out.flush();
                        Thread pump = Thread.ofVirtual().start(() -> {
                            byte[] buf = new byte[CHUNK];
                            try {
                                int n;
                                while ((n = in.read(buf)) > 0) {
                                    sock.write(buf, 0, n);
                                    sock.flush();
                                }
                                ch.shutdownOutput();
                            } catch (IOException ignored) {
                                // Done.
                            }
                        });
                        byte[] buf = new byte[CHUNK];
                        int n;
                        while ((n = sockIn.read(buf)) > 0) {
                            out.write(buf, 0, n);
                            out.flush();
                        }
                        pump.interrupt();
                        return 0;
                    }
                } else if (cmd.isEmpty()) {
                    return 0;
                } else {
                    System.err.println("intent: unsupported helper command " + cmd);
                    return 128;
                }
            }
        } catch (IOException e) {
            System.err.println("intent: " + e.getMessage());
            return 128;
        }
    }
}
