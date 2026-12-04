package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Live-process activation tracking for provider profiles (PROTOCOL §5.54
 * "Activation"; intentd profile_activation.rs). A provider process reads its
 * profile's saved settings once, when it starts. This registry records, per
 * live agent process started under a profile (or a profile-capable base's
 * Default configuration, key {@code default:<base>}), the settings
 * fingerprint it started with, next to the profile's current saved
 * fingerprint. From those it answers {@code activation.runningProcesses} (live
 * processes whose fingerprint differs from the saved one) and an agent's
 * {@code usingEarlierProfileSettings}. Every mutation returns the changes it
 * caused so the caller can publish events. It holds references and opaque
 * fingerprints only, never environment values.
 */
final class ProfileActivation {
    static final String DEFAULT_KEY_PREFIX = "default:";

    /**
     * What a mutation changed: profiles whose count moved, agents whose flag
     * flipped.
     */
    record Changes(Set<String> profiles, List<AgentFlip> agents) {
        boolean isEmpty() {
            return profiles.isEmpty() && agents.isEmpty();
        }
    }

    record AgentFlip(String workspaceId, String agentId, boolean usingEarlier) {}

    private record LiveProcess(String workspaceId, String profileId, String fingerprint,
            long token) {}

    private record Snapshot(int running, Map<String, Object[]> agents) {}

    private final Map<String, LiveProcess> live = new HashMap<>();
    private final Map<String, String> saved = new HashMap<>();
    private final Set<String> deleted = new HashSet<>();
    private long nextToken;

    /**
     * {@code profile_id_of}: the profile id inside a qualified reference,
     * {@code default:<base>} for a profile-capable base, else null.
     */
    static String profileIdOf(String reference) {
        if (reference == null) {
            return null;
        }
        if (ProviderService.PROFILE_BASES.contains(reference)) {
            return DEFAULT_KEY_PREFIX + reference;
        }
        int at = reference.indexOf('@');
        if (at <= 0 || at == reference.length() - 1) {
            return null;
        }
        return reference.substring(at + 1);
    }

    /** The base of a Default configuration's key, else null. */
    static String defaultBaseOf(String key) {
        return key.startsWith(DEFAULT_KEY_PREFIX) ? key.substring(DEFAULT_KEY_PREFIX.length()) : null;
    }

    private boolean stale(LiveProcess p) {
        String s = saved.get(p.profileId());
        return s != null && !s.equals(p.fingerprint());
    }

    private int running(String profileId) {
        int n = 0;
        for (LiveProcess p : live.values()) {
            if (p.profileId().equals(profileId) && stale(p)) {
                n++;
            }
        }
        return n;
    }

    private Snapshot snapshot(String profileId) {
        var agents = new HashMap<String, Object[]>();
        live.forEach((id, p) -> {
            if (p.profileId().equals(profileId)) {
                agents.put(id, new Object[] {p.workspaceId(), stale(p)});
            }
        });
        return new Snapshot(running(profileId), agents);
    }

    private Changes collect(Map<String, Snapshot> before) {
        var profiles = new TreeSet<String>();
        var agents = new ArrayList<AgentFlip>();
        before.forEach(
                (profileId, b) -> {
                    Snapshot a = snapshot(profileId);
                    if (a.running() != b.running()) {
                        profiles.add(profileId);
                    }
                    var ids = new TreeSet<String>(b.agents().keySet());
                    ids.addAll(a.agents().keySet());
                    for (String id : ids) {
                        boolean was = b.agents().containsKey(id) && (Boolean) b.agents().get(id)[1];
                        boolean now = a.agents().containsKey(id) && (Boolean) a.agents().get(id)[1];
                        if (was != now && agents.stream().noneMatch(f -> f.agentId().equals(id))) {
                            Object[] row = a.agents().containsKey(id) ? a.agents().get(id) : b.agents().get(id);
                            agents.add(new AgentFlip((String) row[0], id, now));
                        }
                    }
                });
        return new Changes(profiles, agents);
    }

    /**
     * {@code register}: a process for {@code agentId} started under {@code
     * reference} with {@code fingerprint}; replaces an earlier record for the
     * agent. Null for a reference that is not tracked; else {@code [token,
     * changes]}.
     */
    synchronized Object[] register(String workspaceId, String agentId, String reference,
            String fingerprint) {
        String profileId = profileIdOf(reference);
        if (profileId == null) {
            return null;
        }
        var touched = new TreeSet<String>(List.of(profileId));
        LiveProcess previous = live.get(agentId);
        if (previous != null) {
            touched.add(previous.profileId());
        }
        var before = new HashMap<String, Snapshot>();
        for (String id : touched) {
            before.put(id, snapshot(id));
        }
        long token = ++nextToken;
        saved.putIfAbsent(profileId, fingerprint);
        live.put(agentId, new LiveProcess(workspaceId, profileId, fingerprint, token));
        return new Object[] {token, collect(before)};
    }

    /**
     * {@code unregister}: forget the process registered under {@code token}
     * (a newer registration for the agent is left alone).
     */
    synchronized Changes unregister(String agentId, long token) {
        LiveProcess p = live.get(agentId);
        if (p == null || p.token() != token) {
            return new Changes(Set.of(), List.of());
        }
        var before = new HashMap<String, Snapshot>();
        before.put(p.profileId(), snapshot(p.profileId()));
        live.remove(agentId);
        return collect(before);
    }

    /**
     * {@code saved_changed}: a profile's saved fingerprint changed, or the
     * profile was deleted ({@code fingerprint} null).
     */
    synchronized Changes savedChanged(String profileId, String fingerprint) {
        var before = new HashMap<String, Snapshot>();
        before.put(profileId, snapshot(profileId));
        if (fingerprint != null) {
            saved.put(profileId, fingerprint);
            deleted.remove(profileId);
        } else {
            saved.remove(profileId);
            deleted.add(profileId);
        }
        return collect(before);
    }

    /** {@code activation.runningProcesses} for {@code profileId}. */
    synchronized int runningProcesses(String profileId) {
        return running(profileId);
    }

    /** {@code usingEarlierProfileSettings} for {@code agentId}. */
    synchronized boolean usesEarlierSettings(String agentId) {
        LiveProcess p = live.get(agentId);
        return p != null && stale(p);
    }

    /**
     * {@code SettingsRead}: what a run read of a configuration's settings when
     * it started — no settings (a bare id that carries none), a fingerprint, or
     * untracked (a process this daemon did not see start).
     */
    record SettingsRead(String selection, String kind, String fingerprint) {
        static final String NO_SETTINGS = "none";
        static final String FINGERPRINT = "fingerprint";
        static final String UNTRACKED = "untracked";
    }

    /**
     * {@code process_read}: the settings {@code agentId}'s live process runs
     * for {@code selection}.
     */
    synchronized SettingsRead processRead(String agentId, String selection) {
        String profileId = profileIdOf(selection);
        if (profileId == null) {
            return new SettingsRead(selection, SettingsRead.NO_SETTINGS, null);
        }
        LiveProcess p = live.get(agentId);
        if (p != null && p.profileId().equals(profileId)) {
            return new SettingsRead(selection, SettingsRead.FINGERPRINT, p.fingerprint());
        }
        return new SettingsRead(selection, SettingsRead.UNTRACKED, null);
    }

    /**
     * {@code is_current}: false once an edit moved the saved fingerprint away
     * from the one read, or the profile was deleted.
     */
    synchronized boolean isCurrent(SettingsRead read) {
        String profileId = profileIdOf(read.selection());
        if (profileId == null) {
            return true;
        }
        if (deleted.contains(profileId)) {
            return false;
        }
        if (!SettingsRead.FINGERPRINT.equals(read.kind())) {
            return true;
        }
        String saved = this.saved.get(profileId);
        return saved == null || saved.equals(read.fingerprint());
    }
}
