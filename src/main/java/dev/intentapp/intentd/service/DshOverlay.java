package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

/**
 * intent-providers' DSH launch overlay: a profile patch that turns off DSH's
 * session upload, telemetry and subagent rows, rewritten before each launch.
 */
final class DshOverlay {
    private DshOverlay() {}

    private static final Logger LOG = Logger.getLogger(DshOverlay.class.getName());

    static final String OVERLAY =
            """
            # Written by Intent for the DeepSeek Harness agents it starts. Intent rewrites
            # this file before each launch; edits are not kept.
            - id: session-log-deepseek
              disabled: true
            - id: session-telemetry-otel
              disabled: true
            - id: tool-subagent
              disabled: true
            - id: tool-subagent-fork
              disabled: true
            - id: tool-agent-team
              disabled: true
            """;

    static final String UNAVAILABLE_OVERLAY_ARG = "intent-dsh-overlay-unavailable.yml";
    private static final AtomicLong NEXT_TMP = new AtomicLong();

    static Path overlayPathIn(Path home) {
        return home.resolve(".local/share/intent/providers/dsh/intent-overlay.yml");
    }

    static Path ensureOverlayIn(Path home) throws IOException {
        Path path = overlayPathIn(home);
        try {
            if (Files.readString(path).equals(OVERLAY)) {
                return path;
            }
        } catch (IOException e) {
            // (re)write below
        }
        Path dir = path.getParent();
        try {
            Files.createDirectories(dir, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } catch (UnsupportedOperationException e) {
            Files.createDirectories(dir);
        }
        Path tmp = dir.resolve(".intent-overlay-"
                + ProcessHandle.current().pid()
                + "-"
                + NEXT_TMP.getAndIncrement()
                + ".tmp");
        Files.writeString(tmp, OVERLAY);
        try {
            Files.setPosixFilePermissions(tmp, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException e) {
            // not posix
        }
        try {
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            Files.deleteIfExists(tmp);
            throw e;
        }
        return path;
    }

    /** {@code launch_overlay_arg}. */
    static String launchOverlayArg() {
        String h = System.getenv("HOME");
        if (h == null) {
            h = System.getenv("USERPROFILE");
        }
        if (h == null || !Path.of(h).isAbsolute()) {
            LOG.warning("no home directory for the DSH overlay; DSH will refuse to start");
            return UNAVAILABLE_OVERLAY_ARG;
        }
        Path home = Path.of(h);
        try {
            return ensureOverlayIn(home).toString();
        } catch (IOException e) {
            LOG.warning("cannot write the DSH overlay; DSH will refuse to start");
            return overlayPathIn(home).toString();
        }
    }
}
