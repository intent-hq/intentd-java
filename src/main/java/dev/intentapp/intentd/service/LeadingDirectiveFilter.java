package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;

/**
 * Strips the Codex app's leading {@code ::browser-complete{…}} control
 * directive from streamed assistant text (intentd intent-acp
 * control_marker.rs, intent-hq/intent#10267). Codex-trained models sometimes
 * open a reply with it; Markdown clients would show it verbatim. Only a
 * well-formed directive at the very start of a text block is removed; the
 * same text later in a block, inside code, or malformed stays as written.
 *
 * <p>Feed each chunk of one text block to {@link #push}; call {@link #finish}
 * when the block ends and {@link #reset} before the next block.
 */
final class LeadingDirectiveFilter {
    private static final String DIRECTIVE = "::browser-complete{";

    /**
     * {@code MAX_HELD_BYTES}: past it the held text is released unchanged.
     */
    private static final int MAX_HELD_BYTES = 1024;

    private static final int ABSENT = -1;
    private static final int UNDECIDED = -2;
    private static final int ONLY_DIRECTIVE = -3;

    private final StringBuilder held = new StringBuilder();
    private boolean decided;

    /**
     * {@code scan}: {@link #ABSENT}, {@link #UNDECIDED}, {@link
     * #ONLY_DIRECTIVE}, or the char offset where the directive (and the
     * whitespace after it) ends with non-whitespace text following.
     */
    static int scan(String text) {
        int lead = 0;
        while (lead < text.length() && (text.charAt(lead) == '\n' || text.charAt(lead) == '\r')) {
            lead++;
        }
        String body = text.substring(lead);
        if (body.length() < DIRECTIVE.length()) {
            return DIRECTIVE.startsWith(body) ? UNDECIDED : ABSENT;
        }
        if (!body.startsWith(DIRECTIVE)) {
            return ABSENT;
        }
        boolean inQuote = false;
        boolean escaped = false;
        int close = -1;
        for (int i = DIRECTIVE.length();
             i < body.length();
             i++) {
            char c = body.charAt(i);
            if (c == '\n' || c == '\r') {
                return ABSENT;
            }
            if (inQuote) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    inQuote = false;
                }
                continue;
            }
            if (c == '"') {
                inQuote = true;
            } else if (c == '{') {
                return ABSENT;
            } else if (c == '}') {
                close = i + 1;
                break;
            }
        }
        if (close < 0) {
            return UNDECIDED;
        }
        String rest = body.substring(close);
        String trimmed = rest.stripLeading();
        if (trimmed.isEmpty()) {
            return ONLY_DIRECTIVE;
        }
        return lead + close + (rest.length() - trimmed.length());
    }

    private static int utf8Length(CharSequence s) {
        return s.toString().getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * The part of {@code chunk} to store and stream now; null while the block
     * start is held (it may still be the directive).
     */
    String push(String chunk) {
        if (decided) {
            return chunk;
        }
        held.append(chunk);
        int s = scan(held.toString());
        if ((s == UNDECIDED || s == ONLY_DIRECTIVE) && utf8Length(held) <= MAX_HELD_BYTES) {
            return null;
        }
        decided = true;
        String all = held.toString();
        held.setLength(0);
        return s >= 0 ? all.substring(s) : all;
    }

    /** Whether text is held back. */
    boolean isHolding() {
        return !held.isEmpty();
    }

    /**
     * The held text as it would be kept if the block ended now; null when
     * nothing is held or it is a complete directive.
     */
    String heldText() {
        if (held.isEmpty() || scan(held.toString()) == ONLY_DIRECTIVE) {
            return null;
        }
        return held.toString();
    }

    /**
     * Releases held text at a block boundary: an incomplete or malformed
     * start is returned unchanged; a directive with nothing after it is
     * dropped. Later chunks of the same block pass through.
     */
    String finish() {
        decided = true;
        String h = held.toString();
        held.setLength(0);
        if (h.isEmpty() || scan(h) == ONLY_DIRECTIVE) {
            return null;
        }
        return h;
    }

    /** Starts a new block: its first text is checked again. */
    void reset() {
        held.setLength(0);
        decided = false;
    }
}
