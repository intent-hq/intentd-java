package dev.intentapp.intentd.merge;

/**
 * One diff op, a mutable port of {@code similar::DiffOp} (similar 3.2.1). Every
 * op is stored as {@code old[oldIndex, oldIndex + oldLen)} against {@code
 * new[newIndex, newIndex + newLen)}: an equal run has {@code oldLen == newLen},
 * a delete has {@code newLen == 0} and an insert {@code oldLen == 0}, which
 * gives exactly similar's {@code old_range} / {@code new_range}.
 */
public final class DiffOp {
    public enum Tag {
        EQUAL,
        DELETE,
        INSERT,
        REPLACE
    }

    Tag tag;
    int oldIndex;
    int oldLen;
    int newIndex;
    int newLen;

    private DiffOp(Tag tag, int oldIndex, int oldLen,
                   int newIndex, int newLen) {
        this.tag = tag;
        this.oldIndex = oldIndex;
        this.oldLen = oldLen;
        this.newIndex = newIndex;
        this.newLen = newLen;
    }

    static DiffOp equal(int oldIndex, int newIndex, int len) {
        return new DiffOp(Tag.EQUAL, oldIndex, len, newIndex, len);
    }

    static DiffOp delete(int oldIndex, int oldLen, int newIndex) {
        return new DiffOp(Tag.DELETE, oldIndex, oldLen, newIndex, 0);
    }

    static DiffOp insert(int oldIndex, int newIndex, int newLen) {
        return new DiffOp(Tag.INSERT, oldIndex, 0, newIndex, newLen);
    }

    static DiffOp replace(int oldIndex, int oldLen, int newIndex,
                          int newLen) {
        return new DiffOp(Tag.REPLACE, oldIndex, oldLen, newIndex, newLen);
    }

    DiffOp copy() {
        return new DiffOp(tag, oldIndex, oldLen, newIndex, newLen);
    }

    public Tag tag() {
        return tag;
    }

    public int oldIndex() {
        return oldIndex;
    }

    public int oldLen() {
        return oldLen;
    }

    public int newIndex() {
        return newIndex;
    }

    public int newLen() {
        return newLen;
    }

    int oldEnd() {
        return oldIndex + oldLen;
    }

    int newEnd() {
        return newIndex + newLen;
    }

    boolean isEmpty() {
        return oldLen == 0 && newLen == 0;
    }

    void shiftLeft(int adjust) {
        adjust(-adjust, 0);
    }

    void shiftRight(int adjust) {
        adjust(adjust, 0);
    }

    void growLeft(int adjust) {
        adjust(-adjust, adjust);
    }

    void growRight(int adjust) {
        adjust(0, adjust);
    }

    void shrinkLeft(int adjust) {
        adjust(0, -adjust);
    }

    void shrinkRight(int adjust) {
        adjust(adjust, -adjust);
    }

    /**
     * similar's {@code adjust}: the offset moves both indices; the length moves
     * the op's lengths.
     */
    private void adjust(int offset, int len) {
        oldIndex += offset;
        newIndex += offset;
        if (tag != Tag.INSERT) {
            oldLen += len;
        }
        if (tag != Tag.DELETE) {
            newLen += len;
        }
    }

    void applyTo(DiffHook d) {
        switch (tag) {
            case EQUAL -> d.equal(oldIndex, newIndex, oldLen);
            case DELETE -> d.delete(oldIndex, oldLen, newIndex);
            case INSERT -> d.insert(oldIndex, newIndex, newLen);
            case REPLACE -> d.replace(oldIndex, oldLen, newIndex, newLen);
        }
    }

    /**
     * A compact debug form: {@code E<o>,<n>,<len>}, {@code D<o>,<len>,<n>},
     * {@code I<o>,<n>,<len>}, {@code R<o>,<ol>,<n>,<nl>}.
     */
    @Override
    public String toString() {
        return switch (tag) {
            case EQUAL -> "E" + oldIndex + "," + newIndex + "," + oldLen;
            case DELETE -> "D" + oldIndex + "," + oldLen + "," + newIndex;
            case INSERT -> "I" + oldIndex + "," + newIndex + "," + newLen;
            case REPLACE -> "R"
                    + oldIndex
                    + ","
                    + oldLen
                    + ","
                    + newIndex
                    + ","
                    + newLen;
        };
    }
}
