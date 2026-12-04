package dev.intentapp.intentd.service;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Getting a conversation back to its home provider after a quota failover
 * (PROTOCOL §5.54 "returning to the original provider"; intentd
 * provider_return.rs). A conversation's home is the configuration it ran on
 * before its first automatic switch. Leaving home records a return-after time:
 * the reset time the quota error reports when one parses, else 5 hours. The
 * first message after it starts on home; when home accepts it the
 * conversation is back (one {@code provider_returned} notice, state cleared);
 * when home rejects it for quota the turn fails over as usual and the next
 * return-after is the newly reported reset or a doubling backoff. A manual
 * choice clears the state. The state lives in the session metadata under
 * {@code providerReturn} (internal).
 */
final class ProviderReturn {
    private ProviderReturn() {}

    static final String METADATA_KEY = "providerReturn";
    static final String RETURNED_NOTICE_TYPE = "provider_returned";
    static final String QUOTA_RESET_REASON = "quota-reset";
    static final Duration FALLBACK_RETURN_AFTER = Duration.ofHours(5);
    static final Duration BACKOFF_BASE = Duration.ofHours(1);
    static final Duration BACKOFF_CAP = Duration.ofHours(24);
    static final Duration MAX_REPORTED_HORIZON = Duration.ofDays(7);

    /**
     * {@code ProviderReturnState}; {@code returning} is null, {@code "timer"}
     * or {@code "rotation"}.
     */
    static final class State {
        String home;
        String returnAfter;
        long backoffStep;
        String awayOn;
        String returning;

        Map<String, Object> toJson() {
            var m = new LinkedHashMap<String, Object>();
            m.put("home", home);
            m.put("returnAfter", returnAfter);
            m.put("backoffStep", backoffStep);
            m.put("awayOn", awayOn);
            if (returning != null) {
                m.put("returning", returning);
            }
            return m;
        }

        Instant returnAfterInstant() {
            try {
                return OffsetDateTime.parse(returnAfter).toInstant();
            } catch (DateTimeParseException | NullPointerException e) {
                return null;
            }
        }
    }

    /** {@code read_state_from}: missing, null or unreadable reads as on home. */
    static State read(Object metadata) {
        if (!(metadata instanceof Map<?, ?> md) || !(md.get(METADATA_KEY) instanceof Map<?, ?> v)) {
            return null;
        }
        if (!(v.get("home") instanceof String home) || !(v.get("returnAfter") instanceof String after) || !(v.get("awayOn") instanceof String away)) {
            return null;
        }
        var s = new State();
        s.home = home;
        s.returnAfter = after;
        s.awayOn = away;
        s.backoffStep = v.get("backoffStep") instanceof Number n ? n.longValue() : 0;
        Object r = v.get("returning");
        if (r != null && !"timer".equals(r) && !"rotation".equals(r)) {
            return null;
        }
        s.returning = (String) r;
        return s;
    }

    static String rfc3339(Instant t) {
        return t.truncatedTo(ChronoUnit.SECONDS).toString();
    }

    /** {@code usable_reset}: a reported reset in (now, now + 7 days]. */
    static Instant usableReset(Instant reported, Instant now) {
        return reported != null && reported.isAfter(now) && !reported.isAfter(now.plus(MAX_REPORTED_HORIZON))
                ? reported
                : null;
    }

    /** {@code backoff_delay}: 1 h doubling per failed return, at most 24 h. */
    static Duration backoffDelay(long step) {
        long doublings = Math.min(16, Math.max(0, step - 1));
        Duration d = BACKOFF_BASE.multipliedBy(1L << doublings);
        return d.compareTo(BACKOFF_CAP) > 0 ? BACKOFF_CAP : d;
    }

    /**
     * {@code on_switch}: the state after an automatic switch {@code from} →
     * {@code to}.
     */
    static State onSwitch(State state, String from, String to,
                          Instant reported, Instant now) {
        Instant usable = usableReset(reported, now);
        if (state == null) {
            var s = new State();
            s.home = from;
            s.returnAfter = rfc3339(usable != null ? usable : now.plus(FALLBACK_RETURN_AFTER));
            s.backoffStep = 0;
            s.awayOn = to;
            return s;
        }
        if (to.equals(state.home)) {
            state.awayOn = from;
            state.returning = "rotation";
        } else if (from.equals(state.home)) {
            state = onFailedReturn(state, reported, now);
            state.awayOn = to;
            state.returning = null;
        } else {
            state.awayOn = to;
            state.returning = null;
        }
        return state;
    }

    /**
     * {@code on_skip}: the state after a switch ahead of a turn whose
     * configuration is marked out of quota until {@code until}: leaving home
     * keeps the timer; anything else is a switch.
     */
    static State onSkip(State state, String from, String to,
                        Instant until, Instant now) {
        if (state != null && from.equals(state.home) && !to.equals(state.home)) {
            state.awayOn = to;
            state.returning = null;
            return state;
        }
        return onSwitch(state, from, to, until, now);
    }

    /**
     * {@code on_failed_return}: the next return-after is the reported reset or
     * the next backoff step.
     */
    static State onFailedReturn(State state, Instant reported, Instant now) {
        Instant usable = usableReset(reported, now);
        state.backoffStep = state.backoffStep + 1;
        state.returnAfter = rfc3339(usable != null ? usable : now.plus(backoffDelay(state.backoffStep)));
        return state;
    }

    /** {@code return_due}: an unreadable time is due. */
    static boolean returnDue(State state, Instant now) {
        Instant t = state.returnAfterInstant();
        return t == null || !now.isBefore(t);
    }

    private static final Pattern ISO_RE = Pattern.compile("(\\d{4}-\\d{2}-\\d{2})[T ](\\d{2}:\\d{2}(?::\\d{2}(?:\\.\\d+)?)?)\\s*(Z|[+-]\\d{2}:?\\d{2})?");
    private static final Pattern EPOCH_RE = Pattern.compile("\\|\\s*(\\d{10})\\b");
    private static final Pattern RELATIVE_RE = Pattern.compile("(?i)\\b(?:try again|retry|resets?|available again|again)\\s+(?:in|after)\\s+(\\d+(?:\\.\\d+)?)\\s*(seconds?|secs?|s|minutes?|mins?|m|hours?|hrs?|h|days?|d)\\b");
    private static final Pattern CLOCK_RE = Pattern.compile("(?i)\\bresets?\\s+(?:at\\s+)?(\\d{1,2})(?::(\\d{2}))?\\s*(am|pm)?\\s*(utc|gmt|z)?\\b");

    /**
     * {@code parse_reset_time}: ISO, epoch, relative, then clock time; only a
     * future instant.
     */
    static Instant parseResetTime(String text, Instant now, ZoneId local) {
        if (text == null) {
            return null;
        }
        Instant t = parseIso(text);
        if (t == null) {
            t = parseEpoch(text);
        }
        if (t == null) {
            t = parseRelative(text, now);
        }
        if (t == null) {
            t = parseClock(text, now, local);
        }
        return t != null && t.isAfter(now)
                ? t
                : null;
    }

    private static Instant parseIso(String text) {
        Matcher m = ISO_RE.matcher(text);
        if (!m.find()) {
            return null;
        }
        try {
            LocalDate date = LocalDate.parse(m.group(1));
            LocalTime time = LocalTime.parse(m.group(2));
            LocalDateTime naive = LocalDateTime.of(date, time);
            String off = m.group(3);
            if (off == null || off.equals("Z")) {
                return naive.toInstant(ZoneOffset.UTC);
            }
            String compact = off.replace(":", "");
            ZoneOffset zo = ZoneOffset.of(compact.substring(0, 3) + ":" + compact.substring(3));
            return naive.toInstant(zo);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static Instant parseEpoch(String text) {
        Matcher m = EPOCH_RE.matcher(text);
        if (!m.find()) {
            return null;
        }
        return Instant.ofEpochSecond(Long.parseLong(m.group(1)));
    }

    private static Instant parseRelative(String text, Instant now) {
        Matcher m = RELATIVE_RE.matcher(text);
        if (!m.find()) {
            return null;
        }
        double amount;
        try {
            amount = Double.parseDouble(m.group(1));
        } catch (NumberFormatException e) {
            return null;
        }
        double unit = switch (Character.toLowerCase(m.group(2).charAt(0))) {
            case 's' -> 1.0;
            case 'm' -> 60.0;
            case 'h' -> 3600.0;
            case 'd' -> 86400.0;
            default -> -1;
        };
        double secs = amount * unit;
        if (unit < 0
                || !Double.isFinite(secs)
                || secs <= 0
                || secs > 604_800.0) {
            return null;
        }
        return now.plusSeconds(Math.round(secs));
    }

    private static Instant parseClock(String text, Instant now, ZoneId local) {
        Matcher m = CLOCK_RE.matcher(text);
        if (!m.find()) {
            return null;
        }
        int hour = Integer.parseInt(m.group(1));
        int minute = m.group(2) == null ? 0 : Integer.parseInt(m.group(2));
        String meridiem = m.group(3) == null ? null : m.group(3).toLowerCase(Locale.ROOT);
        if (m.group(2) == null && meridiem == null) {
            return null;
        }
        if ("am".equals(meridiem) && hour == 12) {
            hour = 0;
        } else if ("pm".equals(meridiem) && hour < 12) {
            hour += 12;
        } else if (meridiem != null && hour > 12) {
            return null;
        }
        if (hour > 23 || minute > 59) {
            return null;
        }
        LocalTime time = LocalTime.of(hour, minute);
        ZoneId zone = m.group(4) != null ? ZoneOffset.UTC : local;
        LocalDate today = now.atZone(zone).toLocalDate();
        Instant candidate = LocalDateTime.of(today, time)
                .atZone(zone)
                .toInstant();
        if (candidate.isAfter(now)) {
            return candidate;
        }
        return LocalDateTime.of(today.plusDays(1), time)
                .atZone(zone)
                .toInstant();
    }
}
