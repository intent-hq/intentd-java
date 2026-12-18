package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

/**
 * The bundled Intent view authoring skill and starter kits (intentd {@code
 * skills::add_view_skill}): {@code SKILL.md}, {@code build.mjs}, and the Home
 * and shell starters embedded under {@value #ROOT}.
 */
final class IntentViewKit {
    private IntentViewKit() {}

    static final String SKILL_NAME = "intent-view";
    private static final String ROOT = "/dev/intentapp/intentd/intent-view/";

    private static final List<String> PATHS = List.of(
            "SKILL.md",
            "build.mjs",
            "home/intent-view.json",
            "home/view.css",
            "home/view.js",
            "shell/BenchAgentNavigation.svelte",
            "shell/BenchShell.svelte",
            "shell/FrameBenchSidebar.svelte",
            "shell/intent-view.json",
            "shell/shell.css");

    private static final List<Entry<String, byte[]>> FILES = load();
    private static final String VERSION = computeVersion();

    private static byte[] bytes(String name) {
        try (InputStream in = IntentViewKit.class.getResourceAsStream(ROOT + name)) {
            if (in == null) {
                throw new IllegalStateException("missing intent-view kit resource " + name);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new IllegalStateException("intent-view kit: " + e, e);
        }
    }

    private static List<Entry<String, byte[]>> load() {
        var out = new ArrayList<Entry<String, byte[]>>(PATHS.size());
        for (String path : PATHS) {
            out.add(Map.entry(path, bytes(path)));
        }
        return List.copyOf(out);
    }

    private static String computeVersion() {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            for (var e : FILES) {
                sha.update(e.getKey().getBytes(StandardCharsets.UTF_8));
                sha.update((byte) 0);
                sha.update(e.getValue());
                sha.update((byte) 0);
            }
            return Base64.getEncoder().encodeToString(sha.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static List<Entry<String, byte[]>> skillFiles() {
        return FILES;
    }

    /**
     * Base64 SHA-256 over every path and its bytes, matching {@code
     * add_view_skill}.
     */
    static String skillVersion() {
        return VERSION;
    }
}
