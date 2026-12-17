package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Utf8;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * The streaming {@code git.clone}, ported from intentd's {@code clone_ops}:
 * {@code git clone --progress} in its own process group (LFS smudge skipped,
 * no prompts), stderr parsed into {@code git:clone:progress} frames (phase,
 * percent, message, the receiving transfer counts), and one terminal {@code
 * git:clone:done} carrying a credential-redacted error and its category.
 */
final class GitClone {
    private GitClone() {}

    static final Duration CLONE_TIMEOUT = Duration.ofSeconds(300);
    static final int STDERR_TAIL_MAX = 4096;
    static final int SUBMODULE_LOCAL_CAP = 95;

    private static volatile Supplier<String> githubToken;

    static void useGithubToken(Supplier<String> supplier) {
        githubToken = supplier;
    }

    /** {@code derive_default_target}: the URL's basename without {@code .git}. */
    static String defaultTarget(String url) {
        String trimmed = SetContentRules.trimUnicode(url).replaceAll("/+$", "");
        int cut = Math.max(trimmed.lastIndexOf('/'), trimmed.lastIndexOf(':'));
        String base = trimmed.substring(cut + 1);
        return base.endsWith(".git") ? base.substring(0, base.length() - 4) : base;
    }

    /** {@code resolve_target_path}. */
    static Path resolveTarget(String parentDir, String url, String targetName) {
        String parent = WorkspaceService.expandTilde(parentDir);
        if (parent.isEmpty()) {
            throw RpcException.invalidParams("invalid params: parentDir is required");
        }
        String name = targetName != null ? targetName.strip() : defaultTarget(url);
        if (name.isEmpty()
                || name.equals(".")
                || name.equals("..")
                || name.contains("/")
                || name.contains("\\")) {
            throw RpcException.invalidParams("invalid params: targetName must be a single path segment");
        }
        return Path.of(parent).resolve(name);
    }

    private static boolean isLocalCheckoutOrFilterFailure(String m) {
        return m.contains("clone succeeded, but checkout failed")
                || m.contains("filter-process")
                || m.contains("external filter")
                || (m.contains("git-lfs") && anyOf(m, "command not found", "not found", "is not recognized", "no such file or directory"));
    }

    /** {@code classify_clone_error}: the category's wire code. */
    static String classify(String detail) {
        String m = SearchService.lower(detail);
        boolean localCheckoutOrFilter = isLocalCheckoutOrFilterFailure(m);
        if (m.contains("already exists and is not an empty directory")) {
            return "destination-exists-non-empty";
        }
        if (m.contains("ssh-askpass-intent")
                || (m.contains("cannot exec") && m.contains("askpass"))
                || (m.contains("app.asar") && m.contains("not a directory"))) {
            return "askpass-missing";
        }
        if (anyOf(
                m,
                "authentication failed",
                "could not read username",
                "could not read password",
                "terminal prompts disabled",
                "permission denied (publickey",
                "invalid username or password",
                "http basic: access denied")) {
            return "auth-required";
        }
        if (anyOf(m, "repository not found", "returned error: 404", "404: not found")) {
            return "repo-not-found";
        }
        if (anyOf(m, "returned error: 403", "access denied")) {
            return "access-denied";
        }
        if (anyOf(m, "could not resolve host", "network is unreachable", "connection refused", "connection reset", "timed out",
                "could not connect to")
                || (!localCheckoutOrFilter && anyOf(m, "early eof", "remote end hung up unexpectedly"))) {
            return "network";
        }
        if (localCheckoutOrFilter) {
            return "clone-failed";
        }
        if (anyOf(
                m,
                "is not a valid path",
                "could not create work tree",
                "could not create directory",
                "could not create leading directories",
                "permission denied",
                "read-only file system",
                "no such file or directory",
                "not a directory",
                "file name too long")) {
            return "path-invalid";
        }
        return "clone-failed";
    }

    private static boolean anyOf(String m, String... needles) {
        for (String n : needles) {
            if (m.contains(n)) {
                return true;
            }
        }
        return false;
    }

    // ---- progress parsing --------------------------------------------------------------------

    record Transfer(long received, long total, Long bytes,
                    Long rate) {
        Map<String, Object> toJson() {
            var m = new LinkedHashMap<String, Object>();
            m.put("receivedObjects", received);
            m.put("totalObjects", total);
            if (bytes != null) {
                m.put("receivedBytes", bytes);
            }
            if (rate != null) {
                m.put("bytesPerSecond", rate);
            }
            return m;
        }
    }

    /** {@code parse_git_bytes}: "1.50 MiB" → bytes. */
    static Long parseBytes(String text) {
        int sp = text.indexOf(' ');
        if (sp < 0) {
            return null;
        }
        String number = text.substring(0, sp);
        long scale = switch (text.substring(sp + 1).strip()) {
            case "GiB" -> 1L << 30;
            case "MiB" -> 1L << 20;
            case "KiB" -> 1L << 10;
            case "byte", "bytes" -> 1L;
            default -> -1;
        };
        if (scale < 0) {
            return null;
        }
        int dot = number.indexOf('.');
        String whole = dot < 0 ? number : number.substring(0, dot);
        String frac = dot < 0 ? "" : number.substring(dot + 1);
        try {
            long w = Long.parseUnsignedLong(whole);
            long f = 0;
            if (!frac.isEmpty()) {
                f = Math.multiplyExact(Long.parseUnsignedLong(frac), scale) / (long) Math.pow(10, frac.length());
            }
            return Math.addExact(Math.multiplyExact(w, scale), f);
        } catch (NumberFormatException | ArithmeticException e) {
            return null;
        }
    }

    /**
     * {@code parse_transfer}: the counts of the last "Receiving objects:" line
     * in {@code text}.
     */
    static Transfer parseTransfer(String text) {
        String label = "Receiving objects:";
        String line = null;
        for (String l : text.split("[\r\n]", -1)) {
            if (l.contains(label)) {
                line = l;
            }
        }
        if (line == null) {
            return null;
        }
        String rest = line.substring(line.indexOf(label) + label.length());
        int open = rest.indexOf('(');
        int close = open < 0 ? -1 : rest.indexOf(')', open);
        if (open < 0 || close < 0) {
            return null;
        }
        String[] counts = rest.substring(open + 1, close).split("/", 2);
        if (counts.length != 2) {
            return null;
        }
        long received;
        long total;
        try {
            received = Long.parseUnsignedLong(counts[0].strip());
            total = Long.parseUnsignedLong(counts[1].strip());
        } catch (NumberFormatException e) {
            return null;
        }
        if (total == 0) {
            return null;
        }
        String suffix = rest.substring(close + 1)
                            .replaceAll("^,+", "")
                            .strip();
        Long bytes = null;
        Long rate = null;
        int bar = suffix.indexOf('|');
        if (bar >= 0) {
            String r = suffix.substring(bar + 1)
                             .split(",", -1)[0]
                             .strip();
            Long size = parseBytes(suffix.substring(0, bar).strip());
            Long rr = r.endsWith("/s") ? parseBytes(r.substring(0, r.length() - 2)) : null;
            if (size != null && rr != null) {
                bytes = size;
                rate = rr;
            }
        }
        return new Transfer(received, total, bytes, rate);
    }

    /** {@code percent_after}. */
    static Integer percentAfter(String text, String label) {
        int idx = text.indexOf(label);
        if (idx < 0) {
            return null;
        }
        String rest = text.substring(idx + label.length()).stripLeading();
        int end = 0;
        while (end < rest.length() && rest.charAt(end) >= '0' && rest.charAt(end) <= '9') {
            end++;
        }
        if (end == 0) {
            return null;
        }
        try {
            return (int) Math.min(100, Long.parseLong(rest.substring(0, end)));
        } catch (NumberFormatException e) {
            return 100; // u32 overflow fails the parse in Rust; such widths never appear in practice
        }
    }

    record Frame(String phase, int percent, String message) {}

    static void scanPhases(String text, List<Frame> out) {
        if (text.contains("Counting objects")) {
            out.add(new Frame("counting", 0, "Counting objects..."));
        }
        for (String[] l : new String[][] {{"compressing", "Compressing objects:"}, {"receiving", "Receiving objects:"}, {"resolving", "Resolving deltas:"},
                {"checkout", "Checking out files:"}, {"checkout", "Updating files:"}}) {
            Integer pct = percentAfter(text, l[1]);
            if (pct != null) {
                out.add(new Frame(l[0], pct, l[1] + " " + pct + "%"));
            }
        }
    }

    static int[] phaseSegment(String phase) {
        return switch (phase) {
            case "starting" -> new int[] {0, 0};
            case "counting" -> new int[] {0, 5};
            case "compressing" -> new int[] {5, 15};
            case "receiving" -> new int[] {15, 70};
            case "resolving" -> new int[] {70, 90};
            case "checkout" -> new int[] {90, 100};
            case "complete" -> new int[] {100, 100};
            default -> new int[] {0, 100};
        };
    }

    static int mapSegment(int lo, int hi, int local) {
        lo = Math.min(lo, 100);
        hi = Math.min(hi, 100);
        return hi <= lo ? lo : lo + (hi - lo) * Math.min(local, 100) / 100;
    }

    /** {@code SubmoduleAwareParser} (clone mode). */
    static final class Parser {
        private final boolean submodulesOnly;
        private boolean seenSuperproject;
        private int registered;
        private int started;
        private int checkedOut;
        private int base;
        private int[] slice;

        /** {@code SubmoduleAwareParser::for_clone}. */
        Parser() {
            this(false);
        }

        /**
         * {@code for_submodule_update} when {@code submodulesOnly}: every frame
         * is a submodule frame.
         */
        Parser(boolean submodulesOnly) {
            this.submodulesOnly = submodulesOnly;
        }

        private boolean inSubmodules() {
            return submodulesOnly || started > 0;
        }

        private int completeOne() {
            base = slice != null ? cappedTop(slice) : base + (100 - base) / 2;
            slice = null;
            return base;
        }

        private static int cappedTop(int[] s) {
            return s[0] + (s[1] - s[0]) * SUBMODULE_LOCAL_CAP / 100;
        }

        private void openSlice() {
            if (slice != null) {
                base = cappedTop(slice);
                slice = null;
            }
            int remaining = Math.max(0, registered - started) + 1;
            int width = (100 - base) / remaining;
            slice = new int[] {base, base + width};
        }

        private int slicePercent(int local) {
            return slice == null ? base : slice[0] + (slice[1] - slice[0]) * Math.min(local, SUBMODULE_LOCAL_CAP) / 100;
        }

        private String submoduleMessage() {
            if (registered > 0) {
                int total = Math.max(registered, started);
                return "Cloning submodules (" + Math.clamp(started, 1, total) + "/" + total + ")";
            }
            return "Cloning submodules (" + Math.max(started, 1) + ")";
        }

        List<Frame> parse(String text) {
            var out = new ArrayList<Frame>();
            for (String line : text.split("[\r\n]", -1)) {
                if (!line.isBlank()) {
                    parseLine(line, out);
                }
            }
            return out;
        }

        private void parseLine(String line, List<Frame> out) {
            if (line.contains("registered for path")) {
                registered++;
                return;
            }
            if (line.contains("Cloning into")) {
                if (!submodulesOnly && !seenSuperproject) {
                    seenSuperproject = true;
                    out.add(new Frame("starting", 0, "Cloning repository..."));
                } else {
                    started++;
                    openSlice();
                    out.add(new Frame("submodules", slicePercent(0), submoduleMessage()));
                }
                return;
            }
            if (submodulesOnly && line.contains("Submodule path") && line.contains("checked out")) {
                checkedOut++;
                int pct = completeOne();
                out.add(new Frame("submodules", pct, "Updating submodules (" + checkedOut + ")"));
                return;
            }
            var frames = new ArrayList<Frame>();
            scanPhases(line, frames);
            for (Frame f : frames) {
                if (inSubmodules()) {
                    int[] seg = phaseSegment(f.phase());
                    out.add(new Frame("submodules", slicePercent(mapSegment(seg[0], seg[1], f.percent())), submoduleMessage()));
                } else {
                    out.add(f);
                }
            }
        }
    }

    /**
     * {@code FrameKey::supersedes}: a new frame is published only when it moves
     * the display forward.
     */
    static boolean supersedes(Frame f, Transfer t, Frame lastFrame,
            Transfer lastTransfer) {
        if (lastFrame == null) {
            return true;
        }
        if (!f.phase().equals(lastFrame.phase()) || !f.message().equals(lastFrame.message())) {
            return true;
        }
        if (f.percent() != lastFrame.percent()) {
            return f.percent() > lastFrame.percent();
        }
        return !Objects.equals(t, lastTransfer);
    }

    /**
     * {@code trim_tail}: keep the last {@value #STDERR_TAIL_MAX} bytes, cut at
     * a line start.
     */
    static String trimTail(String tail) {
        byte[] b = tail.getBytes(StandardCharsets.UTF_8);
        if (b.length <= STDERR_TAIL_MAX) {
            return tail;
        }
        int dropTo = b.length - STDERR_TAIL_MAX;
        int cut = -1;
        for (int i = dropTo; i < b.length; i++) {
            if (b[i] == '\n' || b[i] == '\r') {
                cut = i + 1;
                break;
            }
        }
        if (cut < 0 || new String(b, cut, b.length - cut, StandardCharsets.UTF_8).isBlank()) {
            cut = dropTo;
            while (cut < b.length && (b[cut] & 0xC0) == 0x80) {
                cut++;
            }
        }
        return new String(b, cut, b.length - cut, StandardCharsets.UTF_8);
    }

    // ---- the clone -----------------------------------------------------------------------------

    private static void progress(EventBus bus, String workspaceId, String requestId,
            Frame f, Transfer t) {
        var data = new LinkedHashMap<String, Object>();
        data.put("requestId", requestId);
        data.put("phase", f.phase());
        data.put("percent", (long) f.percent());
        data.put("message", f.message());
        if (t != null) {
            data.put("transfer", t.toJson());
        }
        bus.publish("git:clone:progress", workspaceId, data);
    }

    private static void done(EventBus bus, String workspaceId, String requestId,
            boolean ok, String error, String code) {
        var data = new LinkedHashMap<String, Object>();
        data.put("requestId", requestId);
        data.put("ok", ok);
        if (error != null) {
            data.put("error", error);
        }
        if (code != null && !code.equals("clone-failed")) {
            data.put("errorCode", code);
        }
        bus.publish("git:clone:done", workspaceId, data);
    }

    /** Where clone frames go: the legacy events, or a create's progress reporter. */
    interface Sink {
        void progress(Frame f, Transfer t);

        void done(boolean ok, String error, String code);
    }

    /**
     * {@code ProgressSink::Legacy}: {@code git:clone:*} events of {@code
     * requestId}.
     */
    static Sink legacy(EventBus bus, String workspaceId, String requestId) {
        return new Sink() {
            @Override
            public void progress(Frame f, Transfer t) {
                GitClone.progress(bus, workspaceId, requestId, f, t);
            }

            @Override
            public void done(boolean ok, String error, String code) {
                GitClone.done(bus, workspaceId, requestId, ok, error, code);
            }
        };
    }

    /**
     * A failed clone: the category's wire code ("clone-failed" for Other) and
     * the detail.
     */
    record Failure(String code, String detail) {}

    /**
     * {@code run_clone} for the standalone {@code git.clone}: runs to
     * completion on the calling thread.
     */
    static void run(EventBus bus, String requestId, String url,
                    Path target) {
        clone(url, target, false, legacy(bus, "", requestId));
    }

    /** {@code run_clone}: clone {@code url} into {@code target}; null on success. */
    static Failure clone(String url, Path target, boolean recurseSubmodules,
                         Sink sink) {
        sink.progress(new Frame("starting", 0, "Starting clone..."), null);
        if (target.getParent() != null) {
            try {
                Files.createDirectories(target.getParent());
            } catch (IOException ignored) {
                // git reports the failure.
            }
        }
        String token = githubToken == null ? null : githubToken.get();
        var cmd = new ArrayList<String>();
        cmd.add("setsid");
        cmd.add("git");
        if (token != null && !token.isEmpty()) {
            cmd.add("-c");
            cmd.add("credential.https://github.com.helper=");
            cmd.add("-c");
            cmd.add(GitHub.TOKEN_HELPER_CONFIG);
        }
        cmd.add("clone");
        cmd.add("--progress");
        if (recurseSubmodules) {
            cmd.add("--recurse-submodules");
        }
        cmd.add(url);
        cmd.add(target.toString());
        var pb = new ProcessBuilder(cmd).redirectOutput(Redirect.DISCARD);
        GitCli.applyEnhancedGitPath(pb);
        pb.environment().put("GIT_LFS_SKIP_SMUDGE", "1");
        pb.environment().put("GIT_TERMINAL_PROMPT", "0");
        pb.environment().put("LC_ALL", "C");
        if (token != null && !token.isEmpty()) {
            pb.environment().put(GitHub.TOKEN_ENV, token);
        }
        Process p;
        try {
            p = pb.start();
            p.getOutputStream().close();
        } catch (IOException e) {
            String msg = "git spawn failed: " + e.getMessage();
            sink.done(false, msg, null);
            return new Failure("clone-failed", msg);
        }
        String[] tail = {""};
        Thread reader = Thread.ofVirtual().start(() -> {
            var parser = new Parser();
            Frame lastFrame = null;
            Transfer lastTransfer = null;
            try (InputStream in = p.getErrorStream()) {
                var buf = new ByteArrayOutputStream();
                int c;
                while ((c = in.read()) != -1) {
                    buf.write(c);
                    if (c != '\r' && c != '\n') {
                        continue;
                    }
                    String text = Utf8.lossy(buf.toByteArray());
                    buf.reset();
                    Transfer t = parseTransfer(text);
                    for (Frame f : parser.parse(text)) {
                        Transfer ft = f.phase().equals("receiving") ? t : null;
                        if (supersedes(f, ft, lastFrame, lastTransfer)) {
                            lastFrame = f;
                            lastTransfer = ft;
                            sink.progress(f, ft);
                        }
                    }
                    tail[0] = trimTail(tail[0] + text);
                }
                if (buf.size() > 0) {
                    tail[0] = trimTail(tail[0] + Utf8.lossy(buf.toByteArray()));
                }
            } catch (IOException ignored) {
                // The pipe closed.
            }
        });
        boolean finished;
        try {
            finished = p.waitFor(CLONE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            finished = false;
        }
        if (!finished) {
            // The process group (setsid made git its leader) gets SIGTERM, then SIGKILL.
            killGroup(p.pid(), "TERM");
            try {
                if (!p.waitFor(500, TimeUnit.MILLISECONDS)) {
                    killGroup(p.pid(), "KILL");
                    p.destroyForcibly();
                    p.waitFor();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        killGroup(p.pid(), "KILL");
        try {
            reader.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!finished) {
            String msg = "git clone timed out";
            sink.done(false, msg, classify(msg));
            return new Failure(classify(msg), msg);
        }
        if (p.exitValue() == 0) {
            sink.progress(new Frame("complete", 100, "Clone complete!"), null);
            sink.done(true, null, null);
            return null;
        }
        String t = tail[0].strip();
        String status = "exit status: " + p.exitValue();
        String msg = t.isEmpty() ? "git clone failed (" + status + ")" : "git clone failed (" + status + "): " + t;
        String redacted = GitCli.redactCredentials(msg);
        sink.done(false, redacted, classify(redacted));
        return new Failure(classify(redacted), redacted);
    }

    private static void killGroup(long pid, String signal) {
        try {
            new ProcessBuilder("kill", "-" + signal, "--", "-" + pid)
                    .redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD)
                    .start()
                    .waitFor();
        } catch (IOException | InterruptedException ignored) {
            // Already gone.
        }
    }
}
