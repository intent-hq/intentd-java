package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The agent harness text surfaces (intentd {@code intent_services::harness}):
 * every system-generated string that reaches an agent conversation, by
 * harness version. intentd has six text implementations; each registry
 * version maps to one of them ({@link Impl}). Methods are ported as their
 * first consumer needs them and checked against the oracle built from
 * intentd's own harness (TMPDIR {@code harnor-ws}).
 */
final class Harness {
    /** intentd's text implementations, oldest first. */
    enum Impl {
        V1,
        V2_3,
        V2_4,
        V2_9,
        V3_14,
        V3_17
    }

    /** {@code LATEST_VERSION}. */
    static final String LATEST_VERSION = "3.20";

    /** {@code REGISTRY}: version → text implementation. */
    static final Map<String, Impl> REGISTRY = registry();

    private static Map<String, Impl> registry() {
        var m = new LinkedHashMap<String, Impl>();
        for (String v : List.of("1.0", "1.1", "2.0", "2.1", "2.2")) {
            m.put(v, Impl.V1);
        }
        m.put("2.3", Impl.V2_3);
        for (String v : List.of("2.4", "2.5", "2.6", "2.7", "2.8")) {
            m.put(v, Impl.V2_4);
        }
        for (String v : List.of(
                "2.9",
                "2.10",
                "3.0",
                "3.1",
                "3.2",
                "3.3",
                "3.4",
                "3.5",
                "3.6",
                "3.7",
                "3.8",
                "3.9",
                "3.10",
                "3.11",
                "3.12",
                "3.13")) {
            m.put(v, Impl.V2_9);
        }
        for (String v : List.of("3.14", "3.15", "3.16")) {
            m.put(v, Impl.V3_14);
        }
        for (String v : List.of("3.17", "3.18", "3.19", "3.20")) {
            m.put(v, Impl.V3_17);
        }
        return Collections.unmodifiableMap(m);
    }

    final String version;
    final Impl impl;

    private Harness(String version, Impl impl) {
        this.version = version;
        this.impl = impl;
    }

    /** {@code resolve_entry}: an unknown version falls back to the latest. */
    static Harness resolve(String version) {
        Impl impl = version == null ? null : REGISTRY.get(version);
        return impl == null ? latest() : new Harness(version, impl);
    }

    /** {@code latest()}. */
    static Harness latest() {
        return new Harness(LATEST_VERSION, REGISTRY.get(LATEST_VERSION));
    }

    // ---- shared helpers (v1.rs) -----------------------------------------------------------------

    static final String STALE_REDRIVE_NOTE_PREFIX = "[SYSTEM NOTE] This message was queued before you completed";
    static final String DEQUEUE_WAIT_NOTE_PREFIX = "[SYSTEM NOTE] This message was queued at";
    static final String PREEMPTION_ATTRIBUTION_NOTE_PREFIX = "[SYSTEM NOTE] This message interrupted your previous turn.";

    /**
     * {@code single_line_name}: control characters become spaces, whitespace
     * runs collapse to one space; an empty result is absent.
     */
    static String singleLineName(String name) {
        if (name == null) {
            return null;
        }
        var replaced = new StringBuilder();
        name.codePoints().forEach(c -> replaced.appendCodePoint(Character.getType(c) == Character.CONTROL ? ' ' : c));
        var words = new ArrayList<String>();
        var word = new StringBuilder();
        replaced.codePoints().forEach(c -> {
            if (Plugins.rustWhitespace(c)) {
                if (!word.isEmpty()) {
                    words.add(word.toString());
                    word.setLength(0);
                }
            } else {
                word.appendCodePoint(c);
            }
        });
        if (!word.isEmpty()) {
            words.add(word.toString());
        }
        String out = String.join(" ", words);
        return out.isEmpty() ? null : out;
    }

    // ---- queue notes and warnings ---------------------------------------------------------------

    String staleRedriveNote(String reportTimestamp) {
        return "[SYSTEM NOTE] This message was queued before you completed; your completion report was already delivered to your parent at " + reportTimestamp + ". Only call reportToParent again if this message materially changes the outcome — do not re-send the same report.";
    }

    String dequeueWaitNote(String queuedAt, String waited) {
        return "[SYSTEM NOTE] This message was queued at " + queuedAt + " and waited " + waited + " before delivery.";
    }

    String a2aSenderNote(String name, String agentId) {
        String n = singleLineName(name);
        return n != null ? "[MESSAGE FROM AGENT " + n + " (" + agentId + ")]" : "[MESSAGE FROM AGENT (" + agentId + ")]";
    }

    String preemptionAttributionNote() {
        return PREEMPTION_ATTRIBUTION_NOTE_PREFIX + " Any \"interrupted by user\" text, or tool-use rejection telling you to stop and wait for the user, just before this message was caused by this message's delivery, not by the user. Do not wait for the user because of it: act on this message, and re-run an interrupted tool call if it is still needed.";
    }

    String waitDuration(long secs) {
        secs = Math.max(secs, 0);
        long h = secs / 3600;
        long m = (secs % 3600) / 60;
        long s = secs % 60;
        if (h > 0) {
            return h + "h " + m + "m";
        }
        if (m > 0) {
            return m + "m " + s + "s";
        }
        return s + "s";
    }
}
