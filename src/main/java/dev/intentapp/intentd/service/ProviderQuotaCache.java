package dev.intentapp.intentd.service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

import dev.intentapp.intentd.service.ProfileActivation.SettingsRead;

/**
 * Daemon-wide quota health of provider configurations (PROTOCOL §5.54 Backup
 * failover, "Shared quota state"; intentd provider_quota_cache.rs). The latest
 * observation per configuration (a Default configuration by its bare id, a
 * profile by its reference) is shared across every conversation: a quota
 * failure marks it exhausted until the reported reset (or 5 hours), so other
 * conversations skip it at their next turn and in the failover rotation; a
 * first output marks it working, so a conversation away from home goes back
 * without waiting for its own timer. A saved edit or a delete forgets the
 * entry; observations from a process on earlier settings are dropped ({@link
 * ProfileActivation#isCurrent}). Marks are advisory and in memory only.
 */
final class ProviderQuotaCache {
    private static final Logger LOG = Logger.getLogger(ProviderQuotaCache.class.getName());

    /** {@code MARK_DURATION}: the per-conversation fallback return time. */
    static final Duration MARK_DURATION = ProviderReturn.FALLBACK_RETURN_AFTER;

    /**
     * Exhausted ({@code markedAt}, {@code until}) or working ({@code until}
     * null).
     */
    private record Health(Instant markedAt, Instant until) {
        boolean working() {
            return until == null;
        }
    }

    private final Map<String, Health> entries = new HashMap<>();
    private final ProfileActivation activation;

    ProviderQuotaCache(ProfileActivation activation) {
        this.activation = activation;
    }

    /** {@code mark_exhausted}: skipped for a read on earlier settings. */
    synchronized void markExhausted(SettingsRead read, Instant reported, Instant now) {
        Instant usable = ProviderReturn.usableReset(reported, now);
        Instant until = usable != null ? usable : now.plus(MARK_DURATION);
        if (!activation.isCurrent(read)) {
            LOG.info("quota failure on earlier provider settings; shared quota state unchanged: " + read.selection());
            return;
        }
        LOG.info("provider marked out of quota for all conversations: " + read.selection() + " until " + until);
        entries.put(read.selection(), new Health(now, until));
    }

    /**
     * {@code mark_working}: a mark recorded after the attempt started (and not
     * yet expired) stays — that failure is newer than this output.
     */
    synchronized void markWorking(SettingsRead read, Instant attemptStarted, Instant now) {
        if (!activation.isCurrent(read)) {
            return;
        }
        Health previous = entries.get(read.selection());
        if (previous != null && previous.working()) {
            return;
        }
        if (previous != null && !previous.markedAt().isBefore(attemptStarted) && now.isBefore(previous.until())) {
            return;
        }
        if (previous != null) {
            LOG.info("provider quota available again for all conversations: " + read.selection());
        }
        entries.put(read.selection(), new Health(null, null));
    }

    /**
     * {@code forget}: a saved edit or a delete — every conversation tries it
     * again.
     */
    synchronized void forget(String selection) {
        if (entries.remove(selection) != null) {
            LOG.info("provider settings changed; quota state cleared for all conversations: " + selection);
        }
    }

    /** {@code exhausted_until}: an expired mark is dropped. */
    synchronized Instant exhaustedUntil(String selection, Instant now) {
        Health h = entries.get(selection);
        if (h == null || h.working()) {
            return null;
        }
        if (now.isBefore(h.until())) {
            return h.until();
        }
        entries.remove(selection);
        return null;
    }

    boolean isExhausted(String selection, Instant now) {
        return exhaustedUntil(selection, now) != null;
    }

    synchronized boolean isKnownWorking(String selection) {
        Health h = entries.get(selection);
        return h != null && h.working();
    }

    /** {@code exhausted}: the configurations marked out of quota now. */
    synchronized List<String> exhausted(Instant now) {
        entries.values().removeIf(h -> !h.working() && !now.isBefore(h.until()));
        var out = new ArrayList<String>();
        entries.forEach((k, h) -> {
            if (!h.working()) {
                out.add(k);
            }
        });
        return out;
    }
}
