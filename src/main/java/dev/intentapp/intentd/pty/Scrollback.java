package dev.intentapp.intentd.pty;

/**
 * Bounded server-side scrollback (intentd's {@code intent_pty::scrollback}):
 * a ring of the PTY's raw output bytes, with absolute stream offsets that
 * survive eviction and an index of retained newline positions, so line
 * windows are found without scanning the retained prefix. Not thread-safe:
 * the host guards it.
 */
public final class Scrollback {
    /** The default budget per PTY: 512 KiB. */
    public static final int DEFAULT_BYTES = 512 * 1024;

    /** Raw output bytes and their absolute half-open position in the stream. */
    public record Chunk(byte[] bytes, long startOffset, long endOffset) {}

    /**
     * An oldest-indexed line window: {@code bytes} holds lines {@code
     * startLine..endLine} (plus an open OSC sequence's opener when the window
     * starts inside one).
     */
    public record LineSnapshot(byte[] bytes, int totalLines, int startLine,
            int endLine, boolean retainedHasNonWhitespace) {}

    private final int maxBytes;
    private byte[] ring = new byte[0];
    private int head;
    private int len;
    private long[] newlines = new long[16];
    private int nlHead;
    private int nlLen;
    private long streamOffset;
    private long nonWhitespace;

    public Scrollback(int maxBytes) {
        this.maxBytes = maxBytes;
    }

    /** Rust's {@code u8::is_ascii_whitespace}: space, tab, LF, FF, CR (not VT). */
    private static boolean whitespace(byte b) {
        return b == ' '
                || b == '\t'
                || b == '\n'
                || b == 0x0C
                || b == '\r';
    }

    private byte at(int i) {
        return ring[(head + i) % ring.length];
    }

    private long nl(int i) {
        return newlines[(nlHead + i) % newlines.length];
    }

    private void pushNewline(long offset) {
        if (nlLen == newlines.length) {
            var grown = new long[newlines.length * 2];
            for (int i = 0; i < nlLen; i++) {
                grown[i] = nl(i);
            }
            newlines = grown;
            nlHead = 0;
        }
        newlines[(nlHead + nlLen) % newlines.length] = offset;
        nlLen++;
    }

    /** Append {@code data}, dropping the oldest bytes beyond the budget. */
    public void push(byte[] data, int off, int count) {
        long dataStart = streamOffset;
        streamOffset += count;
        if (maxBytes == 0) {
            return;
        }
        int tailLen = Math.min(count, maxBytes);
        int tailOff = off + count - tailLen;
        long tailStart = dataStart + (count - tailLen);
        if (ring.length < maxBytes && len + tailLen > ring.length) {
            int want = (int) Math.min(maxBytes,
                    Math.max((long) ring.length * 2, Math.max(len + tailLen, 4096)));
            var grown = new byte[want];
            for (int i = 0; i < len; i++) {
                grown[i] = at(i);
            }
            ring = grown;
            head = 0;
        }
        for (int i = 0; i < tailLen; i++) {
            byte b = data[tailOff + i];
            if (b == '\n') {
                pushNewline(tailStart + i);
            }
            if (!whitespace(b)) {
                nonWhitespace++;
            }
            if (len == ring.length) {
                if (!whitespace(ring[head])) {
                    nonWhitespace--;
                }
                ring[head] = b;
                head = (head + 1) % ring.length;
            } else {
                ring[(head + len) % ring.length] = b;
                len++;
            }
        }
        long retainedStart = streamOffset - len;
        while (nlLen > 0 && nl(0) < retainedStart) {
            nlHead = (nlHead + 1) % newlines.length;
            nlLen--;
        }
    }

    public void push(byte[] data) {
        push(data, 0, data.length);
    }

    private byte[] copyRange(int start, int end) {
        var out = new byte[end - start];
        for (int i = start; i < end; i++) {
            out[i - start] = at(i);
        }
        return out;
    }

    public byte[] snapshot() {
        return copyRange(0, len);
    }

    public byte[] snapshotTail(int max) {
        return copyRange(Math.max(0, len - max), len);
    }

    /**
     * {@code positioned_snapshot}: the trailing {@code max} bytes with their
     * stream positions.
     */
    public Chunk positionedSnapshot(int max) {
        byte[] bytes = snapshotTail(max);
        return new Chunk(bytes, streamOffset - bytes.length, streamOffset);
    }

    public long endOffset() {
        return streamOffset;
    }

    public int length() {
        return len;
    }

    public void clear() {
        len = 0;
        head = 0;
        nlLen = 0;
        nlHead = 0;
        nonWhitespace = 0;
    }

    /**
     * {@code snapshot_lines}: at most {@code maxLines} lines ending at {@code
     * endLine} (null: the newest line).
     */
    public LineSnapshot snapshotLines(int maxLines, Integer endLine) {
        int total = len == 0 ? 0 : nlLen + 1;
        int end = endLine == null ? total : Math.min(endLine, total);
        int start = Math.max(0, end - maxLines);
        long retainedStart = streamOffset - len;
        int byteStart = lineStart(start, retainedStart);
        int byteEnd = lineStart(end, retainedStart);
        int contextStart = openOscStart(byteStart);
        return new LineSnapshot(copyRange(contextStart >= 0 ? contextStart : byteStart, byteEnd),
                total, start, end, nonWhitespace > 0);
    }

    private int lineStart(int line, long retainedStart) {
        if (line == 0) {
            return 0;
        }
        if (line > nlLen) {
            return len;
        }
        return (int) (nl(line - 1) + 1 - retainedStart);
    }

    /**
     * The unmatched OSC opener ({@code ESC ]}) before {@code byteStart} since
     * the last BEL / ST, or -1.
     */
    private int openOscStart(int byteStart) {
        int index = byteStart;
        while (index > 0) {
            index--;
            if (at(index) == 0x07
                    || (index > 0 && at(index - 1) == 0x1b && at(index) == '\\')) {
                return -1;
            }
            if (index + 1 < byteStart && at(index) == 0x1b && at(index + 1) == ']') {
                return index;
            }
        }
        return -1;
    }
}
