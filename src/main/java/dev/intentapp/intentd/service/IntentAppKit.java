package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

/**
 * The intent-app kit vendored from intent-hq/intent-apps (intentd {@code
 * intent_acp::intent_app_kit}): the {@code intent-app} skill, the manifest
 * schema, the app templates and one copy of the browser SDK, embedded as
 * resources in the order of {@code files.txt}.
 */
final class IntentAppKit {
    private IntentAppKit() {}

    static final String SKILL_NAME = "intent-app";
    private static final String ROOT = "/dev/intentapp/intentd/intent-app-kit/";

    /** {@code intent-hq/intent-apps <commit>}: the vendored upstream revision. */
    static final String UPSTREAM = text("UPSTREAM");

    /** What the daemon adds after the upstream skill. */
    static final String LOCAL_NOTES = text("local-notes.md");

    private static final List<Entry<String, byte[]>> FILES = load();

    private static byte[] bytes(String name) {
        try (InputStream in = IntentAppKit.class.getResourceAsStream(ROOT + name)) {
            if (in == null) {
                throw new IllegalStateException("missing intent-app kit resource " + name);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new IllegalStateException("intent-app kit: " + e, e);
        }
    }

    private static String text(String name) {
        return new String(bytes(name), StandardCharsets.UTF_8);
    }

    private static List<Entry<String, byte[]>> load() {
        var out = new ArrayList<Entry<String, byte[]>>();
        for (String path : text("files.txt").split("\n")) {
            if (!path.isBlank()) {
                out.add(Map.entry(path.strip(), bytes(path.strip())));
            }
        }
        return out;
    }

    /** {@code skill_files}: {@code SKILL.md} with the local notes, then the rest. */
    static List<Entry<String, byte[]>> skillFiles() {
        var out = new ArrayList<Entry<String, byte[]>>();
        for (var e : FILES) {
            if (e.getKey().equals("SKILL.md")) {
                byte[] notes = LOCAL_NOTES.getBytes(StandardCharsets.UTF_8);
                byte[] joined = new byte[e.getValue().length + notes.length];
                System.arraycopy(e.getValue(), 0, joined, 0, e.getValue().length);
                System.arraycopy(notes, 0, joined, e.getValue().length, notes.length);
                out.add(Map.entry(e.getKey(), joined));
            } else {
                out.add(e);
            }
        }
        return out;
    }

    /** {@code skill_version}: FNV-1a over every path and its bytes. */
    static String skillVersion() {
        long hash = 0xcbf29ce484222325L;
        for (var e : skillFiles()) {
            for (byte b : e.getKey().getBytes(StandardCharsets.UTF_8)) {
                hash = (hash ^ (b & 0xff)) * 0x100000001b3L;
            }
            hash = hash * 0x100000001b3L;
            for (byte b : e.getValue()) {
                hash = (hash ^ (b & 0xff)) * 0x100000001b3L;
            }
            hash = hash * 0x100000001b3L;
        }
        return UPSTREAM.strip().replace(' ', '@') + "#" + String.format("%016x", hash);
    }
}
