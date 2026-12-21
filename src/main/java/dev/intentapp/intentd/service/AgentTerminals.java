package dev.intentapp.intentd.service;

import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

import dev.intentapp.intentd.json.Utf8;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.Exit;
import dev.intentapp.intentd.pty.PtyHost.PtyException;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.service.AcpConnection.Failure;
import dev.intentapp.intentd.service.AcpConnection.Incoming;
import dev.intentapp.intentd.service.AgentRuntime.Live;
import dev.intentapp.intentd.service.Workloads.Kind;

/**
 * An agent's client-served {@code terminal/*} requests on the shared PTY host
 * (intentd {@code ClientRequestHandler::handle_terminal} over {@code
 * PtyTerminalHost}). Each PTY is scoped to the request's {@code sessionId}.
 *
 * <p>Differences from intentd, on purpose: the PTYs an agent created are
 * killed when the agent stops (intentd keeps them until the daemon exits), and
 * the GitHub credential environment is not injected yet (Phase 6). The agent
 * temporary folder ({@code TMPDIR} defaults) comes with the real provider
 * launch.
 */
final class AgentTerminals {
    private AgentTerminals() {}

    static final Set<String> METHODS = Set.of("terminal/create", "terminal/output", "terminal/wait_for_exit", "terminal/release", "terminal/kill");

    /** An ACP error reply: code and message. */
    static final class Reply extends Exception {
        final int code;

        Reply(int code, String message) {
            super(message, null, false, false);
            this.code = code;
        }
    }

    static void handle(PtyHost pty, Live l, Incoming r) throws Failure {
        String m = r.method();
        if (!METHODS.contains(m)) {
            l.conn.respondError(r.id(), -32601, "method not found: " + m, null);
            return;
        }
        if (pty == null) {
            l.conn.respondError(r.id(), -32601, m + " is not supported (no terminal host wired)", null);
            return;
        }
        Object result;
        try {
            result = switch (m) {
                        case "terminal/create" -> create(pty, l, r.params());
                        case "terminal/output" -> output(pty, terminalId(m, r.params()));
                        case "terminal/wait_for_exit" -> waitForExit(pty, terminalId(m, r.params()));
                        default -> {
                            long id = resolve(terminalId(m, r.params()));
                            pty.kill(id);
                            l.terminals.remove(id);
                            yield new LinkedHashMap<String, Object>();
                        }
                    };
        } catch (Reply e) {
            l.conn.respondError(r.id(), e.code, e.getMessage(), null);
            return;
        }
        l.conn.respondResult(r.id(), result);
    }

    /** Kills the PTYs a stopped agent left running. */
    static void release(PtyHost pty, Live l) {
        if (pty == null) {
            return;
        }
        for (Long id : List.copyOf(l.terminals)) {
            pty.kill(id);
        }
        l.terminals.clear();
    }

    // ---- requests -------------------------------------------------------------------------------

    private static Map<String, Object> create(PtyHost pty, Live l, Object params) throws Reply {
        Map<?, ?> p = struct(params, "CreateTerminalRequest", 7, List.of("sessionId", "command"));
        String sessionId = (String) p.get("sessionId");
        String command = (String) p.get("command");
        var args = new ArrayList<String>();
        if (p.get("args") instanceof List<?> raw) {
            for (Object o : raw) {
                if (o instanceof String a) {
                    args.add(a);
                }
            }
        }
        var env = new ArrayList<Entry<String, String>>();
        if (p.get("env") instanceof List<?> raw) {
            for (Object o : raw) {
                if (o instanceof Map<?, ?> v && v.get("name") instanceof String k && v.get("value") instanceof String val) {
                    env.add(new SimpleEntry<>(k, val));
                }
            }
        }
        String cwd = p.get("cwd") instanceof String c
                ? c
                : l.root == null ? null : l.root.toString();
        Integer limit = p.get("outputByteLimit") instanceof Long n && n >= 0
                ? (int) Math.min(n, Integer.MAX_VALUE)
                : null;
        TerminalService.ensureTerm(env, System.getenv("TERM"));
        var spec = new Spec(sessionId, command);
        spec.workload = Kind.AGENT_TERMINAL;
        spec.args = args;
        spec.env = env;
        spec.envRemove = TerminalService.SCRUBBED_ENV_VARS
                .stream()
                .filter(k -> env.stream().noneMatch(e -> e.getKey().equals(k)))
                .toList();
        spec.cwd = cwd;
        if (limit != null) {
            spec.scrollbackBytes = limit;
        }
        long id;
        try {
            id = pty.spawn(spec);
        } catch (PtyException e) {
            throw hostError(e);
        }
        l.terminals.add(id);
        var out = new LinkedHashMap<String, Object>();
        out.put("terminalId", PtyHost.idString(id));
        return out;
    }

    private static Map<String, Object> output(PtyHost pty, String terminalId) throws Reply {
        long id = resolve(terminalId);
        byte[] bytes;
        Exit exit;
        try {
            bytes = pty.scrollback(id);
        } catch (PtyException e) {
            throw hostError(e);
        }
        try {
            exit = pty.tryExit(id);
        } catch (PtyException e) {
            exit = null;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("output", Utf8.lossy(bytes));
        out.put("truncated", false);
        if (exit != null) {
            out.put("exitStatus", exitStatus(exit));
        }
        return out;
    }

    private static Map<String, Object> waitForExit(PtyHost pty, String terminalId) throws Reply {
        long id = resolve(terminalId);
        Exit exit = pty.waitExit(id, PtyHost.OUTPUT_EOF_WAIT, false);
        if (exit == null) {
            throw new Reply(-32603, "terminal error: not found: " + terminalId);
        }
        return exitStatus(exit);
    }

    /**
     * ACP {@code TerminalExitStatus}: absent fields are omitted; the signal is
     * never known.
     */
    private static Map<String, Object> exitStatus(Exit exit) {
        var m = new LinkedHashMap<String, Object>();
        if (exit.observed()) {
            m.put("exitCode", Integer.toUnsignedLong(exit.code()));
        }
        return m;
    }

    // ---- parsing --------------------------------------------------------------------------------

    private static String terminalId(String method, Object params) throws Reply {
        String name = switch (method) {
            case "terminal/output" -> "TerminalOutputRequest";
            case "terminal/wait_for_exit" -> "WaitForTerminalExitRequest";
            case "terminal/release" -> "ReleaseTerminalRequest";
            default -> "KillTerminalRequest";
        };
        return (String) struct(params, name, 3, List.of("sessionId", "terminalId")).get("terminalId");
    }

    /**
     * serde's derived struct visit for the required string fields: a map
     * fails on a wrongly typed one in input order, then on the first missing
     * one in declaration order; a sequence is read by position. {@code
     * fieldCount} counts every declared field, as serde's length message does.
     */
    static Map<?, ?> struct(Object params, String name,
                            int fieldCount, List<String> required)
            throws Reply {
        if (params instanceof List<?> seq) {
            var p = new LinkedHashMap<String, Object>();
            for (int i = 0;
                 i < required.size() && i < seq.size();
                 i++) {
                p.put(required.get(i), seq.get(i));
            }
            checkTypes(p, required);
            if (seq.size() < required.size()) {
                throw new Reply(-32602, "invalid params: invalid length "
                        + seq.size()
                        + ", expected struct "
                        + name
                        + " with "
                        + fieldCount
                        + " elements");
            }
            return p;
        }
        if (!(params instanceof Map<?, ?> p)) {
            throw new Reply(-32602, "invalid params: invalid type: " + RepoConfigFile.unexpected(params) + ", expected struct " + name);
        }
        checkTypes(p, required);
        for (String f : required) {
            if (!p.containsKey(f)) {
                throw new Reply(-32602, "invalid params: missing field `" + f + "`");
            }
        }
        return p;
    }

    private static void checkTypes(Map<?, ?> p, List<String> required) throws Reply {
        for (var e : p.entrySet()) {
            if (required.contains(e.getKey()) && !(e.getValue() instanceof String)) {
                throw new Reply(-32602, "invalid params: invalid type: "
                        + RepoConfigFile.unexpected(e.getValue())
                        + ", expected "
                        + (e.getKey().equals("path") ? "path string" : "a string"));
            }
        }
    }

    private static long resolve(String terminalId) throws Reply {
        Long id = PtyHost.parseId(terminalId);
        if (id == null) {
            throw new Reply(-32603, "terminal error: unknown terminal " + terminalId);
        }
        return id;
    }

    private static Reply hostError(PtyException e) {
        return new Reply(-32603, "terminal error: " + (e.notFound ? "not found: " : "internal error: ") + e.getMessage());
    }
}
