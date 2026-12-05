package dev.intentapp.intentd.service;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.ProviderLaunch.Launch;
import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store;

/**
 * Import a provider's existing sessions into Intent ({@code
 * session_import.rs}, PROTOCOL §5.5): {@code agent.importableSessions.list}
 * pages {@code session/list} on each importable provider through a scratch
 * adapter; {@code agent.importSession} brings one session into the
 * workspace checkout (a Claude transcript copy, {@code session/fork}, or the
 * original id), loads it once, stores the replay as the new agent's history
 * and leaves the stored ACP session id for the agent's next turn to reopen.
 */
final class SessionImport {
    static final int DEFAULT_LIMIT = 50;
    static final int MAX_LIMIT = 200;
    static final int MAX_PAGES_PER_PROVIDER = 40;
    static final Duration LISTING_TTL = Duration.ofSeconds(30);
    static final Duration REPLAY_SETTLE = Duration.ofMillis(100);
    static final Duration REPLAY_CAP = Duration.ofSeconds(2);

    private final Store store;
    private final EventBus events;
    private final AgentService agents;

    private record Listing(List<Map<String, Object>> sessions, boolean more, boolean truncated,
                           long at) {
        boolean covers(int need) {
            return !more || sessions.size() >= need;
        }
    }

    private final Map<String, Listing> listings = new ConcurrentHashMap<>();

    SessionImport(Store store, EventBus events, AgentService agents) {
        this.store = store;
        this.events = events;
        this.agents = agents;
    }

    void register(Router router) {
        router.register("agent.importableSessions.list", (p, c) -> list(p));
        router.register("agent.importSession", (p, c) -> importSession(p));
    }

    static Duration providerTimeout() {
        String env = System.getenv("INTENTD_SESSION_IMPORT_TIMEOUT_MS");
        if (env != null) {
            try {
                return Duration.ofMillis(Long.parseUnsignedLong(env));
            } catch (NumberFormatException ignored) {
                // default
            }
        }
        return Duration.ofSeconds(15);
    }

    static boolean mockAvailable() {
        return System.getenv("MOCK_AGENT_SCRIPT_PATH") != null;
    }

    private static String optStrStrict(Map<String, Object> p, String name) {
        Object v = p.get(name);
        if (v == null) {
            return null;
        }
        if (!(v instanceof String s)) {
            throw RpcException.invalidParams(name + " must be a string");
        }
        return s;
    }

    // ---- scratch adapter -----------------------------------------------------------------------

    /** {@code ScratchAdapter}: a provider child with its handshake capabilities. */
    private static final class Scratch implements AutoCloseable {
        Process process;
        AcpConnection conn;
        Launch launch;
        boolean list;
        boolean load;
        boolean fork;
        final List<Map<String, Object>> notes = new ArrayList<>();
        volatile boolean collecting;

        boolean importable() {
            return list && load;
        }

        @Override
        public void close() {
            conn.close();
            McpService.reapProcess(process);
            try {
                process.waitFor(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (launch != null) {
                launch.release();
            }
        }
    }

    /**
     * {@code open_scratch_adapter}: spawn, initialize, read the session
     * capabilities.
     */
    private Scratch openScratch(String provider, Path cwd) {
        if (!DaemonMode.maySpawnProviderLocally()) {
            throw DaemonMode.refusal("starting a provider adapter");
        }
        var argv = new ArrayList<String>();
        Launch launch = null;
        Path processCwd = cwd;
        Map<String, String> env = null;
        if (provider.equals("mock")) {
            argv.add("node");
            argv.add(System.getenv("MOCK_AGENT_SCRIPT_PATH"));
        } else {
            try {
                launch = ProviderLaunch.build(provider, null, null, cwd, "ask",
                        agents::settingValue, null);
            } catch (ProviderLaunch.Failure f) {
                throw RpcException.internal(f.getMessage());
            }
            if (Files.isExecutable(Path.of("/usr/bin/setsid"))) {
                argv.add("/usr/bin/setsid");
            }
            argv.addAll(launch.argv);
            processCwd = launch.processCwd;
            env = launch.env;
        }
        var pb = new ProcessBuilder(Workloads.wrap(Kind.ADAPTER, argv)).directory(processCwd.toFile());
        if (env != null) {
            pb.environment().clear();
            pb.environment().putAll(env);
        }
        var sc = new Scratch();
        sc.launch = launch;
        try {
            sc.process = pb.start();
        } catch (IOException e) {
            if (launch != null) {
                launch.release();
            }
            throw RpcException.internal("failed to spawn provider: " + FileService.ioText(e));
        }
        sc.conn = new AcpConnection(sc.process.getOutputStream(), sc.process.getInputStream(), sc.process.getErrorStream(),
                List.of());
        sc.conn.onNotification(n -> {
            if (sc.collecting) {
                synchronized (sc.notes) {
                    sc.notes.add(n);
                }
            }
        });
        sc.conn.onRequest(r -> {
            try {
                if ("session/request_permission".equals(r.method())) {
                    var outcome = new LinkedHashMap<String, Object>();
                    outcome.put("outcome", "cancelled");
                    sc.conn.respondResult(r.id(), Map.of("outcome", outcome));
                } else {
                    sc.conn.respondError(r.id(), -32601, "Method not found", null);
                }
            } catch (AcpConnection.Failure ignored) {
                // gone
            }
        });
        try {
            var init = AgentRuntime.initialize(sc.conn);
            if (init.get("agentCapabilities") instanceof Map<?, ?> caps) {
                sc.load = Boolean.TRUE.equals(caps.get("loadSession"));
                if (caps.get("sessionCapabilities") instanceof Map<?, ?> s) {
                    sc.list = s.get("list") != null;
                    sc.fork = s.get("fork") != null;
                }
            }
        } catch (AcpConnection.Failure f) {
            sc.close();
            throw RpcException.internal(f.getMessage());
        }
        return sc;
    }

    // ---- listing -------------------------------------------------------------------------------

    private static boolean listsNewestFirst(String provider) {
        return List.of("claude-code", "pi", "mock").contains(provider);
    }

    private record Page(List<Map<String, Object>> sessions, String next) {}

    @SuppressWarnings("unchecked")
    private static Page listPage(AcpConnection conn, String cursor, Duration timeout) throws AcpConnection.Failure {
        var params = new LinkedHashMap<String, Object>();
        if (cursor != null) {
            params.put("cursor", cursor);
        }
        Object res = conn.request("session/list", params, timeout);
        if (!(res instanceof Map<?, ?> m) || !(m.get("sessions") instanceof List<?> rows)) {
            throw AcpConnection.Failure.protocol("invalid session/list response: no sessions");
        }
        var out = new ArrayList<Map<String, Object>>();
        for (Object r : rows) {
            if (r instanceof Map<?, ?> row) {
                out.add((Map<String, Object>) row);
            }
        }
        String next = m.get("nextCursor") instanceof String s && !s.isEmpty()
                ? s
                : null;
        return new Page(out, next);
    }

    /**
     * {@code cached_or_list} + {@code list_one_provider}: an Ok listing,
     * "unsupported", or an error text.
     */
    private Object listProvider(String provider, Path cwd, int need) {
        int want = listsNewestFirst(provider) ? need : Integer.MAX_VALUE;
        var cached = listings.get(provider);
        if (cached != null && System.nanoTime() - cached.at() < LISTING_TTL.toNanos() && cached.covers(want)) {
            return cached;
        }
        long deadline = System.nanoTime() + providerTimeout().toNanos();
        Scratch sc;
        try {
            sc = openScratch(provider, cwd);
        } catch (RpcException e) {
            return e.detail();
        }
        try (sc) {
            if (!sc.importable()) {
                return "unsupported";
            }
            var sessions = new ArrayList<Map<String, Object>>();
            String cursor = null;
            int pages = 0;
            String end;
            String failure = null;
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    end = "timedOut";
                    break;
                }
                Page page;
                try {
                    page = listPage(sc.conn, cursor, Duration.ofNanos(remaining));
                } catch (AcpConnection.Failure f) {
                    if ("timeout".equals(f.kind) || System.nanoTime() >= deadline) {
                        end = "timedOut";
                    } else {
                        end = "failed";
                        failure = f.getMessage();
                    }
                    break;
                }
                pages++;
                sessions.addAll(page.sessions());
                if (page.next() == null) {
                    end = "done";
                    break;
                }
                if (sessions.size() >= want) {
                    end = "enough";
                    break;
                }
                if (pages >= MAX_PAGES_PER_PROVIDER) {
                    end = "pageCap";
                    break;
                }
                cursor = page.next();
            }
            if (end.equals("timedOut") && sessions.isEmpty()) {
                return "timed out";
            }
            if (end.equals("failed") && sessions.isEmpty()) {
                return failure;
            }
            var listing = new Listing(sessions, end.equals("enough"),
                    !end.equals("done") && !end.equals("enough"), System.nanoTime());
            listings.put(provider, listing);
            return listing;
        }
    }

    /** {@code import_candidates}. */
    private List<String> candidates(String provider) {
        if (provider != null) {
            boolean known = AgentService.provider(provider) != null && !provider.contains("@");
            if (!known || (provider.equals("mock") && !mockAvailable())) {
                throw RpcException.invalidParams("invalid params: provider: unknown provider \"" + provider + "\"");
            }
            return List.of(provider);
        }
        var out = new ArrayList<String>();
        for (var p : ProviderService.PROVIDERS) {
            String id = (String) p.get("id");
            if (id.equals("mock")) {
                if (mockAvailable()) {
                    out.add(id);
                }
                continue;
            }
            try {
                agents.ensureProviderAvailable("agent.importableSessions.list", id);
                out.add(id);
            } catch (RuntimeException e) {
                // not enabled, not installed or not signed in
            }
        }
        return out;
    }

    private static int decodeCursor(String cursor) {
        if (cursor == null) {
            return 0;
        }
        if (cursor.startsWith("o:")) {
            try {
                return Integer.parseUnsignedInt(cursor.substring(2));
            } catch (NumberFormatException ignored) {
                // falls through
            }
        }
        throw RpcException.invalidParams("invalid params: cursor: not a cursor from this method");
    }

    private Object list(Params p) {
        DaemonMode.refuse("agent.importableSessions.list");
        var raw = p.raw();
        String provider = optStrStrict(raw, "provider");
        if (provider != null && SkillService.rustTrim(provider).isEmpty()) {
            provider = null;
        }
        String query = optStrStrict(raw, "query");
        String cursor = optStrStrict(raw, "cursor");
        Object rawLimit = raw.get("limit");
        Integer limit = null;
        if (rawLimit != null) {
            if (!(rawLimit instanceof Long l) || l < 1) {
                throw RpcException.invalidParams("limit must be a positive integer");
            }
            limit = (int) Math.min(l, Integer.MAX_VALUE);
        }
        int lim = limit == null ? DEFAULT_LIMIT : limit;
        if (lim > MAX_LIMIT) {
            throw RpcException.invalidParams("invalid params: limit: must be between 1 and " + MAX_LIMIT);
        }
        int offset = decodeCursor(cursor);
        String q = query == null ? null : SkillService.rustTrim(query);
        if (q != null && q.isEmpty()) {
            q = null;
        }
        int need = q != null ? Integer.MAX_VALUE : (int) Math.min((long) offset + lim, Integer.MAX_VALUE);
        var cands = candidates(provider);
        Path cwd = Path.of(System.getProperty("java.io.tmpdir"));
        var results = new Object[cands.size()];
        var threads = new ArrayList<Thread>();
        for (int i = 0; i < cands.size(); i++) {
            int idx = i;
            String prov = cands.get(i);
            threads.add(Thread.ofVirtual().start(() -> results[idx] = agents.providerDisabled(prov) ? "provider is not enabled" : listProvider(prov, cwd, need)));
        }
        for (var t : threads) {
            try {
                t.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        var rows = new ArrayList<Map<String, Object>>();
        var providers = new ArrayList<Object>();
        boolean more = false;
        for (int i = 0; i < cands.size(); i++) {
            String prov = cands.get(i);
            var cfg = AgentService.provider(prov);
            String label = cfg == null ? prov : (String) cfg.get("displayName");
            var status = new LinkedHashMap<String, Object>();
            status.put("id", prov);
            status.put("label", label);
            Object r = results[i];
            if (r instanceof Listing listing) {
                status.put("status", "ok");
                if (listing.truncated()) {
                    status.put("truncated", true);
                }
                more |= listing.more();
                for (var s : listing.sessions()) {
                    if (s.get("sessionId") instanceof String id && !id.isEmpty()) {
                        var row = new LinkedHashMap<String, Object>();
                        row.put("__provider", prov);
                        row.put("__raw", s);
                        rows.add(row);
                    }
                }
            } else if ("unsupported".equals(r)) {
                status.put("status", "unsupported");
            } else {
                status.put("status", "error");
                status.put("error", r == null ? "listing task failed" : r);
            }
            providers.add(status);
        }
        if (q != null) {
            String needle = q.toLowerCase(Locale.ROOT);
            rows.removeIf(row -> {
                var s = (Map<?, ?>) row.get("__raw");
                for (String k : List.of("title", "cwd", "sessionId")) {
                    if (s.get(k) instanceof String v && v.toLowerCase(Locale.ROOT).contains(needle)) {
                        return false;
                    }
                }
                return true;
            });
        }
        rows.sort(Comparator.comparing((Map<String, Object> row) -> updatedAt(row), Comparator.nullsFirst(Comparator.<String>naturalOrder()))
                .reversed());
        var page = new ArrayList<Map<String, Object>>();
        for (int i = offset;
             i < rows.size() && i < (long) offset + lim;
             i++) {
            page.add(
                    wire((String) rows.get(i).get("__provider"),
                            (Map<?, ?>) rows.get(i).get("__raw")));
        }
        attachRepoRoots(page);
        var out = new LinkedHashMap<String, Object>();
        out.put("sessions", page);
        out.put("providers", providers);
        if ((long) offset + lim < rows.size() || more) {
            out.put("nextCursor", "o:" + (offset + lim));
        }
        return out;
    }

    private static String updatedAt(Map<String, Object> row) {
        return ((Map<?, ?>) row.get("__raw")).get("updatedAt") instanceof String s ? s : null;
    }

    /** {@code Listed::to_wire}. */
    static Map<String, Object> wire(String provider, Map<?, ?> raw) {
        String sessionId = raw.get("sessionId") instanceof String s ? s : "";
        String title = raw.get("title") instanceof String t && !SkillService.rustTrim(t).isEmpty()
                ? SkillService.rustTrim(t)
                : sessionId;
        var out = new LinkedHashMap<String, Object>();
        out.put("provider", provider);
        out.put("sessionId", sessionId);
        out.put("title", title);
        out.put("cwd", raw.get("cwd") instanceof String c ? c : "");
        out.put("updatedAt", raw.get("updatedAt") instanceof String u ? u : null);
        if (raw.get("_meta") instanceof Map<?, ?> meta) {
            if (meta.get("gitBranch") instanceof String b) {
                out.put("gitBranch", b);
            }
            if (meta.get("messageCount") instanceof Long n && n >= 0) {
                out.put("messageCount", n);
            }
        }
        return out;
    }

    /** {@code attach_repo_roots}: each distinct cwd's git top level. */
    private static void attachRepoRoots(List<Map<String, Object>> page) {
        var roots = new HashMap<String, String>();
        for (var row : page) {
            String cwd = (String) row.get("cwd");
            if (cwd.isEmpty() || roots.containsKey(cwd)) {
                continue;
            }
            roots.put(cwd, repoRoot(cwd));
        }
        for (var row : page) {
            String root = roots.get(row.get("cwd"));
            if (root != null) {
                row.put("repoRoot", root);
            }
        }
    }

    /** {@code resolve_repo_root}. */
    static String repoRoot(String cwd) {
        Path path = Path.of(cwd);
        if (!path.isAbsolute() || !Files.isDirectory(path)) {
            return null;
        }
        var r = GitCli.run(path, Duration.ofSeconds(2), "rev-parse", "--show-toplevel");
        if (!r.ok()) {
            return null;
        }
        String top = r.out().endsWith("\n") ? r.out().substring(0, r.out().length() - 1) : r.out();
        return !top.isEmpty()
                        && top.indexOf('\n') < 0
                        && top.indexOf('\r') < 0
                        && top.indexOf('\0') < 0
                        && Path.of(top).isAbsolute()
                ? top
                : null;
    }

    // ---- import --------------------------------------------------------------------------------

    /**
     * {@code claude_project_slug}: non-alphanumerics become '-'; long names
     * keep 200 + a hash.
     */
    static String claudeProjectSlug(String cwd) {
        var sb = new StringBuilder();
        for (int i = 0; i < cwd.length(); i++) {
            char c = cwd.charAt(i);
            boolean alnum = (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9');
            sb.append(alnum ? c : '-');
        }
        String slug = sb.toString();
        if (slug.length() <= 200) {
            return slug;
        }
        int hash = 0;
        for (int i = 0; i < cwd.length(); i++) {
            hash = (hash << 5) - hash + cwd.charAt(i);
        }
        return slug.substring(0, 200) + "-" + Long.toString(Math.abs((long) hash), 36);
    }

    static boolean safeSessionId(String id) {
        return !id.isEmpty() && id.length() <= 200 && id.chars().allMatch(c ->
                (c >= 'a' && c <= 'z')
                        || (c >= 'A' && c <= 'Z')
                        || (c >= '0' && c <= '9')
                        || c == '-'
                        || c == '_');
    }

    static Path claudeConfigDir() {
        String env = System.getenv("CLAUDE_CONFIG_DIR");
        if (env != null && !env.isEmpty()) {
            return Path.of(env);
        }
        String home = System.getenv("HOME");
        return home != null && !home.isEmpty()
                ? Path.of(home, ".claude")
                : Path.of(".claude");
    }

    private static boolean claudeLayout(String provider) {
        return provider.equals("claude-code") || (provider.equals("mock") && "claude".equals(System.getenv("MOCK_AGENT_SESSION_STORE")));
    }

    private static String rebase(String value, String from, String to) {
        String f = from;
        while (f.endsWith("/")) {
            f = f.substring(0, f.length() - 1);
        }
        if (!value.startsWith(f)) {
            return null;
        }
        String rest = value.substring(f.length());
        return rest.isEmpty() || rest.startsWith("/")
                ? to + rest
                : null;
    }

    /**
     * {@code fork_claude_transcript}: copy under a new id, cwd values moved to
     * the checkout.
     */
    @SuppressWarnings("unchecked")
    static void forkClaudeTranscript(Path source, Path target, String newId,
            String sourceCwd, String targetCwd)
            throws IOException {
        Files.createDirectories(target.getParent());
        try (BufferedReader in = Files.newBufferedReader(source, StandardCharsets.UTF_8);
             BufferedWriter out = Files.newBufferedWriter(target, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            String line;
            while ((line = in.readLine()) != null) {
                String written = line;
                try {
                    if (Json.parse(line) instanceof Map<?, ?> m) {
                        var row = (Map<String, Object>) m;
                        if (row.containsKey("sessionId")) {
                            row.put("sessionId", newId);
                        }
                        if (row.get("cwd") instanceof String cwd) {
                            String moved = rebase(cwd, sourceCwd, targetCwd);
                            if (moved != null) {
                                row.put("cwd", moved);
                            }
                        }
                        written = Json.write(row);
                    }
                } catch (RuntimeException ignored) {
                    // not JSON: copied verbatim
                }
                out.write(written);
                out.write('\n');
            }
        }
    }

    private static Path findClaudeSession(Path projects, String id) {
        try (var dirs = Files.list(projects)) {
            for (Path dir : dirs.toList()) {
                Path f = dir.resolve(id + ".jsonl");
                if (Files.isRegularFile(f)) {
                    return f;
                }
            }
        } catch (IOException ignored) {
            // no projects folder
        }
        return null;
    }

    private static String claudeSessionCwd(Path path) {
        try (var lines = Files.lines(path)) {
            for (String line : (Iterable<String>) lines::iterator) {
                try {
                    if (Json.parse(line) instanceof Map<?, ?> m && m.get("cwd") instanceof String c) {
                        return c;
                    }
                } catch (RuntimeException ignored) {
                    // skip
                }
            }
        } catch (IOException | UncheckedIOException ignored) {
            // unreadable
        }
        return null;
    }

    private static RpcException sessionError(String sessionId, String message) {
        String lower = message.toLowerCase(Locale.ROOT);
        if (lower.contains("not found") || lower.contains("no such") || lower.contains("does not exist")) {
            return RpcException.notFound("not found: session " + sessionId);
        }
        return RpcException.internal("session " + sessionId + ": " + message);
    }

    private record Imported(String sessionId, String sourceCwd, boolean forked,
                            String title, List<Map<String, Object>> messages) {}

    @SuppressWarnings("unchecked")
    private Object importSession(Params p) {
        DaemonMode.refuse("agent.importSession");
        var raw = p.raw();
        String ws = AgentService.requireWorkspace(raw);
        String provider = GitService.requireStr(p, "provider");
        String sessionId = GitService.requireStr(p, "sessionId");
        String name = optStrStrict(raw, "name");
        if (SkillService.rustTrim(sessionId).isEmpty()) {
            throw RpcException.invalidParams("invalid params: sessionId: required");
        }
        candidates(provider);
        if (!provider.equals("mock")) {
            agents.ensureProviderAvailable("agent.importSession", provider);
        }
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("not found: workspace " + ws));
        Path worktree = GitService.worktreePath(w);
        if (worktree == null || !Files.isDirectory(worktree)) {
            throw RpcException.invalidParams("invalid params: workspaceId: workspace " + ws + " has no checkout folder to import into");
        }
        Imported imported;
        try (Scratch sc = openScratch(provider, worktree)) {
            imported = importOnAdapter(sc, provider, sessionId, worktree);
        }
        String title = name != null && !SkillService.rustTrim(name).isEmpty()
                ? SkillService.rustTrim(name)
                : imported.title() != null ? imported.title() : "Imported session";
        var meta = new LinkedHashMap<String, Object>();
        meta.put("provider", provider);
        meta.put("sourceSessionId", sessionId);
        meta.put("sessionId", imported.sessionId());
        meta.put("forked", imported.forked());
        meta.put("sourceCwd", imported.sourceCwd());
        meta.put("handoffPending", true);
        var create = new LinkedHashMap<String, Object>();
        create.put("workspaceId", ws);
        create.put("name", title);
        create.put("provider", provider);
        create.put("nameExplicitlySet", true);
        create.put("metadata", Map.of("importedSession", meta));
        var created = agents.create(create);
        String agentId = (String) ((Map<String, Object>) created.get("agent")).get("id");
        store.tx(db -> store.exec(db, "UPDATE agent_session SET acp_session_id = ?, last_turn_provider = ?, last_turn_model = NULL WHERE id = ?",
                imported.sessionId(), provider, agentId));
        String now = Ids.now();
        int count = 0;
        for (var m : imported.messages()) {
            agents.runtime.appendMessage(agentId, EventBus.uuidV7(), (String) m.get("role"),
                    m.get("blocks"), null, now);
            count++;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", agentId);
        data.put("replacedCount", (long) count);
        events.publishAgent("agent:updated", ws, agentId, data);
        var get = new LinkedHashMap<String, Object>();
        get.put("agentId", agentId);
        get.put("workspaceId", ws);
        Object agent = agents.runtime.router.call("agent.get", get, null);
        var out = new LinkedHashMap<String, Object>();
        out.put("agent",
                agent instanceof Map<?, ?> am && am.get("agent") != null
                        ? am.get("agent")
                        : agent);
        out.put("sessionId", imported.sessionId());
        out.put("forked", imported.forked());
        out.put("messageCount", (long) count);
        return out;
    }

    /** {@code import_on_adapter}. */
    private Imported importOnAdapter(Scratch sc, String provider, String sourceId,
            Path worktree) {
        if (!sc.load) {
            throw RpcException.invalidParams("invalid params: provider: \"" + provider + "\" cannot load its sessions");
        }
        String title = null;
        String sourceCwd = null;
        var cached = listings.get(provider);
        Map<String, Object> listed = null;
        if (cached != null && System.nanoTime() - cached.at() < LISTING_TTL.toNanos()) {
            listed = cached.sessions()
                           .stream()
                           .filter(s -> sourceId.equals(s.get("sessionId")))
                           .findFirst()
                           .orElse(null);
        }
        if (listed == null && sc.list) {
            listed = findListed(sc, sourceId);
        }
        if (listed != null) {
            title = listed.get("title") instanceof String t && !SkillService.rustTrim(t).isEmpty()
                    ? SkillService.rustTrim(t)
                    : null;
            sourceCwd = listed.get("cwd") instanceof String c && !c.isEmpty()
                    ? c
                    : null;
        }
        String sessionId;
        boolean forked;
        Path relocated = null;
        Duration timeout = providerTimeout().compareTo(Duration.ofSeconds(60)) > 0 ? providerTimeout() : Duration.ofSeconds(60);
        if (claudeLayout(provider)) {
            if (!safeSessionId(sourceId)) {
                throw RpcException.notFound("not found: session " + sourceId);
            }
            Path projects = claudeConfigDir().resolve("projects");
            Path source = findClaudeSession(projects, sourceId);
            if (source == null) {
                throw RpcException.notFound("not found: session " + sourceId);
            }
            String firstCwd = claudeSessionCwd(source);
            if (firstCwd == null) {
                firstCwd = "";
            }
            if (!firstCwd.isEmpty()) {
                sourceCwd = firstCwd;
            }
            String newId = UUID.randomUUID().toString();
            String targetCwd = worktree.toString();
            Path target = projects.resolve(claudeProjectSlug(targetCwd)).resolve(newId + ".jsonl");
            try {
                forkClaudeTranscript(source, target, newId, firstCwd, targetCwd);
            } catch (IOException e) {
                throw RpcException.internal("copy session " + sourceId + ": " + FileService.ioText(e));
            }
            relocated = target;
            sessionId = newId;
            forked = true;
        } else if (sc.fork) {
            var params = new LinkedHashMap<String, Object>();
            params.put("sessionId", sourceId);
            params.put("cwd", worktree.toString());
            params.put("mcpServers", List.of());
            try {
                Object res = sc.conn.request("session/fork", params, timeout);
                if (!(res instanceof Map<?, ?> m) || !(m.get("sessionId") instanceof String id) || id.isEmpty()) {
                    throw sessionError(sourceId, "protocol error: invalid session/fork response: no sessionId");
                }
                sessionId = id;
            } catch (AcpConnection.Failure f) {
                throw sessionError(sourceId, f.getMessage());
            }
            forked = true;
        } else {
            sessionId = sourceId;
            forked = false;
        }
        synchronized (sc.notes) {
            sc.notes.clear();
        }
        sc.collecting = true;
        try {
            AcpSession.loadSession(sc.conn, sessionId, worktree.toString(), List.of(),
                    null);
        } catch (AcpConnection.Failure f) {
            sc.collecting = false;
            if (relocated != null) {
                try {
                    Files.deleteIfExists(relocated);
                } catch (IOException ignored) {
                    // best-effort
                }
            }
            throw sessionError(sourceId, f.getMessage());
        }
        // collect_replay: let late updates settle (100 ms quiet, 2 s cap).
        long capAt = System.nanoTime() + REPLAY_CAP.toNanos();
        int seen = -1;
        while (System.nanoTime() < capAt) {
            int n;
            synchronized (sc.notes) {
                n = sc.notes.size();
            }
            if (n == seen) {
                break;
            }
            seen = n;
            try {
                Thread.sleep(REPLAY_SETTLE);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        sc.collecting = false;
        List<Map<String, Object>> notes;
        synchronized (sc.notes) {
            notes = new ArrayList<>(sc.notes);
        }
        return new Imported(sessionId, sourceCwd, forked, title, AgentRuntime.replayToMessages(notes));
    }

    private static Map<String, Object> findListed(Scratch sc, String sessionId) {
        String cursor = null;
        for (int i = 0; i < MAX_PAGES_PER_PROVIDER; i++) {
            Page page;
            try {
                page = listPage(sc.conn, cursor, providerTimeout());
            } catch (AcpConnection.Failure f) {
                return null;
            }
            for (var s : page.sessions()) {
                if (sessionId.equals(s.get("sessionId"))) {
                    return s;
                }
            }
            if (page.next() == null) {
                return null;
            }
            cursor = page.next();
        }
        return null;
    }

    /** {@code import_handoff_note}. */
    static String handoffNote(String provider, String sourceCwd, String checkout,
            String workspaceTitle) {
        var lines = new ArrayList<String>();
        String titled = workspaceTitle != null && !SkillService.rustTrim(workspaceTitle).isEmpty()
                ? " (\"" + workspaceTitle + "\")"
                : "";
        lines.add("This conversation was started in the " + provider + " CLI and has been imported into Intent. You are now an agent in an Intent workspace" + titled + ".");
        if (sourceCwd != null
                && !sourceCwd.isEmpty()
                && checkout != null
                && !sourceCwd.equals(checkout)) {
            lines.add("Paths in the earlier conversation under "
                    + sourceCwd
                    + " now live under "
                    + checkout
                    + "; work in "
                    + checkout
                    + ".");
        } else if (checkout != null) {
            lines.add("Work in " + checkout + ".");
        }
        lines.add("Follow Intent's instructions where they conflict with earlier ones. Use the ws.* tools for notes, tasks, other agents and pull requests. Tools named earlier in the conversation may not exist here. Uncommitted changes from the original folder were not copied.");
        return String.join("\n", lines);
    }
}
