package dev.intentapp.intentd.service;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.BitSet;
import java.util.Locale;
import java.util.Map;

/**
 * The 5-field UTC cron grammar intentd's hook scheduler accepts (croner with
 * seconds disallowed and sloppy ranges): minute, hour, day of month, month,
 * day of week, with {@code *}, {@code ?}, lists, ranges, steps ({@code a/n}
 * is the sloppy {@code a-max/n}), month and weekday names, {@code L} (last
 * day of the month) and the {@code @yearly} family. Day of month and day of
 * week combine with OR when both are restricted, as croner's default does.
 */
final class Cron {
    /** A parse or schedule failure; the message follows croner's wording loosely. */
    static final class CronError extends Exception {
        CronError(String message) {
            super(message);
        }
    }

    private static final Map<String, String> PRESETS = Map.of(
            "@yearly", "0 0 1 1 *",
            "@annually", "0 0 1 1 *",
            "@monthly", "0 0 1 * *",
            "@weekly", "0 0 * * 0",
            "@daily", "0 0 * * *",
            "@midnight", "0 0 * * *",
            "@hourly", "0 * * * *");
    private static final String[] MONTHS = {
        "JAN",
        "FEB",
        "MAR",
        "APR",
        "MAY",
        "JUN",
        "JUL",
        "AUG",
        "SEP",
        "OCT",
        "NOV",
        "DEC"
    };
    private static final String[] DAYS = {"SUN", "MON", "TUE", "WED", "THU", "FRI",
            "SAT"};

    private final BitSet minutes;
    private final BitSet hours;
    private final BitSet days;
    private final BitSet months;
    private final BitSet weekdays;
    private final boolean lastDay;
    private final boolean domStar;
    private final boolean dowStar;

    private Cron(
            BitSet minutes,
            BitSet hours,
            BitSet days,
            BitSet months,
            BitSet weekdays,
            boolean lastDay,
            boolean domStar,
            boolean dowStar) {
        this.minutes = minutes;
        this.hours = hours;
        this.days = days;
        this.months = months;
        this.weekdays = weekdays;
        this.lastDay = lastDay;
        this.domStar = domStar;
        this.dowStar = dowStar;
    }

    static Cron parse(String expr) throws CronError {
        String e = expr.strip();
        String preset = PRESETS.get(e.toLowerCase(Locale.ROOT));
        if (preset != null) {
            e = preset;
        }
        String[] parts = e.split("\\s+");
        if (parts.length != 5) {
            throw new CronError("Invalid pattern: expected 5 fields, found " + parts.length);
        }
        BitSet min = field(parts[0], 0, 59, null, "minute");
        BitSet hour = field(parts[1], 0, 23, null, "hour");
        String dom = parts[2];
        boolean last = false;
        if (dom.equalsIgnoreCase("L")) {
            last = true;
            dom = "?";
        }
        BitSet day = field(dom, 1, 31, null, "day of month");
        BitSet month = field(parts[3], 1, 12, MONTHS, "month");
        BitSet dow = field(parts[4], 0, 7, DAYS, "day of week");
        if (dow.get(7)) {
            dow.set(0);
            dow.clear(7);
        }
        boolean domStar = !last && isStar(parts[2]);
        boolean dowStar = isStar(parts[4]);
        return new Cron(min, hour, day, month, dow, last,
                domStar, dowStar);
    }

    private static boolean isStar(String f) {
        return f.equals("*") || f.equals("?");
    }

    private static BitSet field(String spec, int min, int max,
            String[] names, String what)
            throws CronError {
        var bits = new BitSet(max + 1);
        for (String item : spec.split(",", -1)) {
            if (item.isEmpty()) {
                throw new CronError("Invalid pattern: empty " + what + " list item");
            }
            int step = 1;
            String range = item;
            int slash = item.indexOf('/');
            if (slash >= 0) {
                range = item.substring(0, slash);
                step = number(item.substring(slash + 1), null, 0, what);
                if (step < 1) {
                    throw new CronError("Invalid pattern: step must be at least 1 in " + what);
                }
            }
            int lo;
            int hi;
            if (range.equals("*") || range.equals("?")) {
                lo = min;
                hi = max;
            } else if (range.contains("-")) {
                int dash = range.indexOf('-');
                lo = number(range.substring(0, dash), names, min, what);
                hi = number(range.substring(dash + 1), names, min, what);
            } else {
                lo = number(range, names, min, what);
                hi = slash >= 0 ? max : lo;
            }
            if (lo < min || hi > max || lo > hi) {
                throw new CronError("Invalid pattern: " + what + " value out of range: " + item);
            }
            for (int v = lo; v <= hi; v += step) {
                bits.set(v);
            }
        }
        return bits;
    }

    private static int number(String s, String[] names, int min,
            String what)
            throws CronError {
        if (names != null) {
            for (int i = 0; i < names.length; i++) {
                if (names[i].equalsIgnoreCase(s)) {
                    return names == MONTHS ? i + 1 : i;
                }
            }
        }
        if (s.isEmpty() || !s.chars().allMatch(Character::isDigit) || s.length() > 4) {
            throw new CronError("Invalid pattern: invalid " + what + " value: " + s);
        }
        return Integer.parseInt(s);
    }

    private boolean dayMatches(LocalDate d) {
        boolean dom = lastDay ? d.getDayOfMonth() == d.lengthOfMonth() : days.get(d.getDayOfMonth());
        boolean dow = weekdays.get(d.getDayOfWeek().getValue() % 7);
        if (domStar && dowStar) {
            return true;
        }
        if (domStar) {
            return dow;
        }
        if (dowStar) {
            return dom;
        }
        return dom || dow;
    }

    /**
     * The first matching minute strictly after {@code after} (UTC), or null
     * within ~5 years.
     */
    ZonedDateTime next(ZonedDateTime after) {
        ZonedDateTime t = after.withZoneSameInstant(ZoneOffset.UTC)
                               .truncatedTo(ChronoUnit.MINUTES)
                               .plusMinutes(1);
        LocalDate limit = t.toLocalDate().plusYears(5);
        while (t.toLocalDate().isBefore(limit)) {
            if (!months.get(t.getMonthValue())) {
                t = t.withDayOfMonth(1)
                     .withHour(0)
                     .withMinute(0)
                     .plusMonths(1);
                continue;
            }
            if (!dayMatches(t.toLocalDate())) {
                t = t.withHour(0)
                     .withMinute(0)
                     .plusDays(1);
                continue;
            }
            if (!hours.get(t.getHour())) {
                t = t.withMinute(0).plusHours(1);
                continue;
            }
            if (!minutes.get(t.getMinute())) {
                t = t.plusMinutes(1);
                continue;
            }
            return t;
        }
        return null;
    }
}
