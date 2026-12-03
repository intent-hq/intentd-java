package dev.intentapp.intentd.service;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitClone.Frame;
import dev.intentapp.intentd.service.GitClone.Parser;
import dev.intentapp.intentd.service.GitClone.Sink;
import dev.intentapp.intentd.service.GitClone.Transfer;
import dev.intentapp.intentd.service.RepoCache.Event;

/**
 * {@code workspace.create { progressId }} milestones (intentd's {@code
 * create_progress::CreateProgress}): {@code git:clone:progress} frames that
 * never go backwards and skip repeats, then one {@code git:clone:done}.
 */
final class CreateProgress {
    private final EventBus bus;
    private final String workspaceId;
    private final String requestId = UUID.randomUUID().toString();
    private final String progressId;
    private long lastPercent;
    private List<Object> lastFrame;
    private boolean done;

    CreateProgress(EventBus bus, String workspaceId, String progressId) {
        this.bus = bus;
        this.workspaceId = workspaceId;
        this.progressId = progressId;
    }

    static final int CLONE_SEGMENT_END = 85;
    static final int SUBMODULE_SEGMENT_START = 70;

    /** {@code clone_overall_percent}: a clone frame on the create's 0–85 scale. */
    static int cloneOverallPercent(String phase, int percent) {
        return switch (phase) {
            case "submodules" -> GitClone.mapSegment(SUBMODULE_SEGMENT_START, CLONE_SEGMENT_END, percent);
            case "complete" -> CLONE_SEGMENT_END;
            default -> {
                int[] seg = GitClone.phaseSegment(phase);
                yield GitClone.mapSegment(0, SUBMODULE_SEGMENT_START, GitClone.mapSegment(seg[0], seg[1], percent));
            }
        };
    }

    void milestone(String phase, long percent, String message) {
        emit(phase, percent, message, null);
    }

    /**
     * {@code clone_progress}: "complete" becomes the checkout milestone
     * "Repository cloned".
     */
    void cloneProgress(String phase, int percent, String message,
                       Transfer transfer) {
        boolean complete = phase.equals("complete");
        emit(complete ? "checkout" : phase, cloneOverallPercent(phase, percent),
                complete ? "Repository cloned" : message, transfer);
    }

    static final int CACHE_REFRESH_FETCH_LO = 5;
    static final int CACHE_REFRESH_FETCH_HI = 60;

    /**
     * {@code cache_ensure_reporter}: repository-cache events as create
     * frames (clone output on the clone scale; a refresh fetch, steps and
     * submodule output as "cache" / "submodules" milestones).
     */
    Consumer<Event> cacheSink() {
        var state = new Object() {
            Parser clone = new Parser();
            final Parser sub = new Parser(true);
            boolean refreshFetch;
        };
        return e -> {
            switch (e.kind()) {
                case "clone" -> {
                    if (state.refreshFetch) {
                        for (Frame f : state.clone.parse(e.text())) {
                            int[] seg = GitClone.phaseSegment(f.phase());
                            milestone("cache", GitClone.mapSegment(CACHE_REFRESH_FETCH_LO, CACHE_REFRESH_FETCH_HI, GitClone.mapSegment(seg[0], seg[1], f.percent())),
                                    f.message());
                        }
                    } else {
                        Transfer t = GitClone.parseTransfer(e.text());
                        for (Frame f : state.clone.parse(e.text())) {
                            cloneProgress(f.phase(), f.percent(), f.message(),
                                    f.phase().equals("receiving") ? t : null);
                        }
                    }
                }
                case "submodule" -> {
                    for (Frame f : state.sub.parse(e.text())) {
                        cloneProgress(f.phase(), f.percent(), f.message(),
                                null);
                    }
                }
                default -> {
                    String step = e.text();
                    if (step.equals("fetch")) {
                        state.refreshFetch = true;
                    }
                    if (step.equals("re-clone")) {
                        state.refreshFetch = false;
                        state.clone = new Parser();
                    }
                    switch (step) {
                        case "fetch" -> milestone("cache", CACHE_REFRESH_FETCH_LO, "Refreshing repository cache...");
                        case "re-clone" -> milestone("cache", CACHE_REFRESH_FETCH_LO, "Rebuilding repository cache...");
                        case "reset" -> milestone("cache", CACHE_REFRESH_FETCH_HI, "Updating cache branch...");
                        case "submodule-sync" -> milestone("submodules", SUBMODULE_SEGMENT_START, "Syncing submodules...");
                        case "submodule-update" -> milestone("submodules", SUBMODULE_SEGMENT_START, "Updating submodules...");
                        case "clean" -> milestone("cache", CLONE_SEGMENT_END - 1, "Cleaning repository cache...");
                        case "fresh" -> milestone("cache", CLONE_SEGMENT_END - 1, "Repository cache is fresh");
                        default -> {
                            // Not reported.
                        }
                    }
                }
            }
        };
    }

    /** {@code submodule_hydration_reporter}: submodule output on the 89–94 slice. */
    Consumer<String> submoduleHydrationSink() {
        var parser = new Parser(true);
        return text -> {
            for (Frame f : parser.parse(text)) {
                milestone("submodules", GitClone.mapSegment(89, 94, f.percent()), f.message());
            }
        };
    }

    /**
     * The reporter as a clone sink: frames map onto the create scale; the
     * clone's own done is dropped.
     */
    Sink cloneSink() {
        return new Sink() {
            @Override
            public void progress(Frame f, Transfer t) {
                cloneProgress(f.phase(), f.percent(), f.message(),
                        t);
            }

            @Override
            public void done(boolean ok, String error, String code) {
                // The create reports its own done.
            }
        };
    }

    private synchronized void emit(String phase, long percent, String message,
            Transfer transfer) {
        if (done || bus == null) {
            return;
        }
        long pct = Math.max(Math.min(percent, 100), lastPercent);
        List<Object> frame = Arrays.asList(phase, pct, message, transfer);
        if (Objects.equals(frame, lastFrame)) {
            return;
        }
        lastPercent = pct;
        lastFrame = frame;
        var data = new LinkedHashMap<String, Object>();
        data.put("requestId", requestId);
        data.put("phase", phase);
        data.put("percent", pct);
        data.put("message", message);
        data.put("progressId", progressId);
        if (transfer != null) {
            data.put("transfer", transfer.toJson());
        }
        bus.publish("git:clone:progress", workspaceId, data);
    }

    private synchronized boolean takeDone() {
        if (done) {
            return false;
        }
        done = true;
        return true;
    }

    private void doneEvent(boolean ok, String error) {
        if (bus == null) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("requestId", requestId);
        data.put("ok", ok);
        if (error != null) {
            data.put("error", error);
        }
        data.put("progressId", progressId);
        bus.publish("git:clone:done", workspaceId, data);
    }

    void doneOk() {
        milestone("complete", 100, "Workspace ready");
        if (takeDone()) {
            doneEvent(true, null);
        }
    }

    /** {@code done_err} with the error's display text, credentials redacted. */
    void doneErr(RpcException e) {
        if (takeDone()) {
            String text = e.code() == RpcException.INTERNAL && e.toError().get("data") instanceof String detail
                    ? "internal error: " + detail
                    : e.getMessage();
            doneEvent(false, GitCli.redactCredentials(text));
        }
    }
}
