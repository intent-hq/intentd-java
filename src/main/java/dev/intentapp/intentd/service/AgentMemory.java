package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.store.Store;

/**
 * {@code agent.memoryUsage}: each live agent's provider process tree with
 * its resident memory, largest first ({@code agent_memory_usage} over the
 * descendant-tree sampler). Port difference: the tree is sampled on demand
 * (the original reads its last periodic sweep), and agents run for other
 * backends are never listed.
 */
final class AgentMemory {
    private final Store store;
    private final AgentRuntime runtime;

    AgentMemory(Store store, AgentRuntime runtime) {
        this.store = store;
        this.runtime = runtime;
    }

    void register(Router router) {
        router.register("agent.memoryUsage", (p, c) -> usage());
    }

    record Proc(long pid, long parentPid, String name,
                String cmdline, long memoryBytes) {}

    static Long rssBytes(long pid) {
        try {
            for (String line : Files.readAllLines(Path.of("/proc/" + pid + "/status"))) {
                if (line.startsWith("VmRSS:")) {
                    String[] parts = line.substring(6)
                                         .trim()
                                         .split("\\s+");
                    return Long.parseLong(parts[0]) * 1024L;
                }
            }
            return null;
        } catch (IOException | RuntimeException e) {
            try {
                var proc = new ProcessBuilder("ps", "-o", "rss=", "-p", Long.toString(pid)).start();
                String out = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
                proc.waitFor();
                return out.isEmpty() ? null : Long.parseLong(out) * 1024L;
            } catch (IOException | RuntimeException e2) {
                return null;
            } catch (InterruptedException e2) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
    }

    static String name(ProcessHandle h) {
        try {
            String comm = Files.readString(Path.of("/proc/" + h.pid() + "/comm")).strip();
            if (!comm.isEmpty()) {
                return comm;
            }
        } catch (IOException | RuntimeException e) {
            // fall back to the command
        }
        return h.info()
                .command()
                .map(c -> Path.of(c)
                        .getFileName()
                        .toString())
                .orElse("");
    }

    static String cmdline(ProcessHandle h) {
        try {
            byte[] raw = Files.readAllBytes(Path.of("/proc/" + h.pid() + "/cmdline"));
            var args = new ArrayList<String>();
            int start = 0;
            for (int i = 0; i < raw.length; i++) {
                if (raw[i] == 0) {
                    args.add(new String(raw, start, i - start, StandardCharsets.UTF_8));
                    start = i + 1;
                }
            }
            if (start < raw.length) {
                args.add(new String(raw, start, raw.length - start, StandardCharsets.UTF_8));
            }
            return CmdlineRedact.redactArgs(args);
        } catch (IOException | RuntimeException e) {
            var info = h.info();
            var args = new ArrayList<String>();
            info.command().ifPresent(args::add);
            info.arguments().ifPresent(a -> args.addAll(Arrays.asList(a)));
            return CmdlineRedact.redactArgs(args);
        }
    }

    /** One agent's tree: the root and every descendant, with its parent. */
    static List<Proc> tree(long rootPid) {
        var out = new ArrayList<Proc>();
        var root = ProcessHandle.of(rootPid);
        if (root.isEmpty()) {
            return out;
        }
        var seen = new HashSet<Long>();
        var stack = new ArrayList<ProcessHandle>();
        stack.add(root.get());
        seen.add(rootPid);
        long rootParent = root.get()
                              .parent()
                              .map(ProcessHandle::pid)
                              .orElse(0L);
        while (!stack.isEmpty()) {
            var h = stack.removeLast();
            Long rss = rssBytes(h.pid());
            if (rss != null) {
                long parent = h.pid() == rootPid ? rootParent : h.parent()
                        .map(ProcessHandle::pid)
                        .orElse(0L);
                out.add(new Proc(h.pid(), parent, name(h),
                        cmdline(h), rss));
            }
            h.children().forEach(child -> {
                if (seen.add(child.pid())) {
                    stack.add(child);
                }
            });
        }
        return out;
    }

    Map<String, Object> usage() {
        var pids = runtime.livePids();
        var agents = new ArrayList<Map<String, Object>>();
        long total = 0;
        for (var e : pids.entrySet()) {
            var rows = store.tx(db -> store.rows(db, "SELECT name, workspace_id, provider, model FROM agent_session WHERE id = ?",
                    e.getKey()));
            if (rows.isEmpty()) {
                continue;
            }
            var session = rows.getFirst();
            var procs = new ArrayList<>(tree(e.getValue()));
            long bytes = procs.stream()
                              .mapToLong(Proc::memoryBytes)
                              .sum();
            total += bytes;
            procs.sort((a, b) -> Long.compare(b.memoryBytes(), a.memoryBytes()));
            var row = new LinkedHashMap<String, Object>();
            row.put("agentId", e.getKey());
            row.put("agentName", session.get("name"));
            row.put("workspaceId", session.get("workspace_id"));
            row.put("provider", session.get("provider") == null ? "" : session.get("provider"));
            row.put("rootPid", e.getValue());
            row.put("processCount", (long) procs.size());
            row.put("memoryBytes", bytes);
            var list = new ArrayList<Object>();
            for (var pr : procs) {
                var m = new LinkedHashMap<String, Object>();
                m.put("pid", pr.pid());
                m.put("parentPid", pr.parentPid());
                m.put("name", pr.name());
                m.put("cmdline", pr.cmdline());
                m.put("memoryBytes", pr.memoryBytes());
                list.add(m);
            }
            row.put("processes", list);
            if (session.get("model") != null) {
                row.put("model", session.get("model"));
            }
            agents.add(row);
        }
        agents.sort((a, b) -> {
            int c = Long.compare((Long) b.get("memoryBytes"), (Long) a.get("memoryBytes"));
            return c != 0 ? c : ((String) a.get("agentId")).compareTo((String) b.get("agentId"));
        });
        var out = new LinkedHashMap<String, Object>();
        out.put("sampledAt", Ids.now());
        out.put("totalBytes", total);
        out.put("agents", agents);
        return out;
    }
}
