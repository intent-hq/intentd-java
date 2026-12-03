package dev.intentapp.intentd.merge;

import java.util.ArrayList;
import java.util.List;

import dev.intentapp.intentd.merge.DiffOp.Tag;

/**
 * Port of {@code similar::algorithms::Compact} (similar 3.2.1): buffers the
 * ops, slides deletes and inserts up and down to join hunks, then replays them
 * into the wrapped hook. similar keeps long op lists in a gap buffer for speed;
 * it tests that the gap buffer and the plain vector give the same result, so
 * this port uses a list.
 */
final class Compact implements DiffHook {
    private final DiffHook d;
    private final List<DiffOp> ops = new ArrayList<>();
    private final int[] old;
    private final int[] neu;

    Compact(DiffHook d, int[] old, int[] neu) {
        this.d = d;
        this.old = old;
        this.neu = neu;
    }

    @Override
    public void equal(int oldIndex, int newIndex, int len) {
        ops.add(DiffOp.equal(oldIndex, newIndex, len));
    }

    @Override
    public void delete(int oldIndex, int oldLen, int newIndex) {
        ops.add(DiffOp.delete(oldIndex, oldLen, newIndex));
    }

    @Override
    public void insert(int oldIndex, int newIndex, int newLen) {
        ops.add(DiffOp.insert(oldIndex, newIndex, newLen));
    }

    @Override
    public void finish() {
        shiftAll();
        normalizeCursors(ops);
        for (DiffOp op : ops) {
            op.applyTo(d);
        }
        d.finish();
    }

    private void shiftAll() {
        for (Tag pass : new Tag[] {Tag.DELETE, Tag.INSERT}) {
            int pointer = 0;
            while (pointer < ops.size()) {
                if (ops.get(pointer).tag == pass) {
                    pointer = shiftUp(pointer);
                    pointer = shiftDown(pointer);
                }
                pointer++;
            }
        }
    }

    private static void normalizeCursors(List<DiffOp> ops) {
        int oldCursor = 0;
        int newCursor = 0;
        if (!ops.isEmpty()) {
            oldCursor = ops.getFirst().oldIndex;
            newCursor = ops.getFirst().newIndex;
        }
        for (DiffOp op : ops) {
            switch (op.tag) {
                case EQUAL, REPLACE -> {
                    oldCursor = op.oldEnd();
                    newCursor = op.newEnd();
                }
                case DELETE -> {
                    op.newIndex = newCursor;
                    oldCursor = op.oldEnd();
                }
                case INSERT -> {
                    op.oldIndex = oldCursor;
                    newCursor = op.newEnd();
                }
            }
        }
    }

    private void swapAdjacentInsertDelete(int left) {
        int right = left + 1;
        int oldStart = ops.get(left).oldIndex;
        int oldEnd = ops.get(right).oldEnd();
        int newStart = ops.get(left).newIndex;
        int newEnd = ops.get(right).newEnd();
        DiffOp a = ops.get(left);
        ops.set(left, ops.get(right));
        ops.set(right, a);
        DiffOp l = ops.get(left);
        if (l.tag == Tag.INSERT) {
            l.oldIndex = oldStart;
        } else {
            l.newIndex = newStart;
        }
        DiffOp r = ops.get(right);
        if (r.tag == Tag.INSERT) {
            r.oldIndex = oldEnd;
        } else {
            r.newIndex = newEnd;
        }
    }

    private Tag tagAt(int index) {
        return index >= 0 && index < ops.size()
                ? ops.get(index).tag
                : null;
    }

    private int shiftUp(int pointer) {
        while (pointer >= 1) {
            DiffOp prevOp = ops.get(pointer - 1).copy();
            DiffOp thisOp = ops.get(pointer).copy();
            Tag t = thisOp.tag;
            Tag p = prevOp.tag;
            if (t == Tag.INSERT && p == Tag.EQUAL) {
                int suffixLen = Diff.commonSuffixLen(old, prevOp.oldIndex, prevOp.oldEnd(), neu, thisOp.newIndex,
                        thisOp.newEnd());
                if (suffixLen > 0) {
                    if (tagAt(pointer + 1) == Tag.EQUAL) {
                        ops.get(pointer + 1).growLeft(suffixLen);
                    } else {
                        ops.add(pointer + 1,
                                DiffOp.equal(prevOp.oldEnd() - suffixLen, thisOp.newEnd() - suffixLen, suffixLen));
                    }
                    ops.get(pointer).shiftLeft(suffixLen);
                    ops.get(pointer - 1).shrinkLeft(suffixLen);
                    if (ops.get(pointer - 1).isEmpty()) {
                        ops.remove(pointer - 1);
                        pointer--;
                    }
                } else if (ops.get(pointer - 1).isEmpty()) {
                    ops.remove(pointer - 1);
                    pointer--;
                } else {
                    break;
                }
            } else if (t == Tag.DELETE && p == Tag.EQUAL) {
                if (tagAt(pointer - 2) != Tag.DELETE) {
                    break;
                }
                int suffixLen = Diff.commonSuffixLen(old, thisOp.oldIndex, thisOp.oldEnd(), neu, prevOp.newIndex,
                        prevOp.newEnd());
                if (suffixLen != 0) {
                    if (tagAt(pointer + 1) == Tag.EQUAL) {
                        ops.get(pointer + 1).growLeft(suffixLen);
                    } else {
                        ops.add(pointer + 1,
                                DiffOp.equal(thisOp.oldEnd() - suffixLen, prevOp.newEnd() - suffixLen, suffixLen));
                    }
                    ops.get(pointer).shiftLeft(suffixLen);
                    ops.get(pointer - 1).shrinkLeft(suffixLen);
                    if (ops.get(pointer - 1).isEmpty()) {
                        ops.remove(pointer - 1);
                        pointer--;
                    }
                } else if (ops.get(pointer - 1).isEmpty()) {
                    ops.remove(pointer - 1);
                    pointer--;
                } else {
                    break;
                }
            } else if ((t == Tag.INSERT && p == Tag.DELETE)
                    || (t == Tag.DELETE && p == Tag.INSERT)) {
                swapAdjacentInsertDelete(pointer - 1);
                pointer--;
            } else if (t == Tag.INSERT && p == Tag.INSERT) {
                ops.get(pointer - 1).growRight(thisOp.newLen);
                ops.remove(pointer);
                pointer--;
            } else if (t == Tag.DELETE && p == Tag.DELETE) {
                ops.get(pointer - 1).growRight(thisOp.oldLen);
                ops.remove(pointer);
                pointer--;
            } else {
                throw new IllegalStateException("unexpected tag");
            }
        }
        return pointer;
    }

    private int shiftDown(int pointer) {
        while (pointer + 1 < ops.size()) {
            DiffOp nextOp = ops.get(pointer + 1).copy();
            DiffOp thisOp = ops.get(pointer).copy();
            Tag t = thisOp.tag;
            Tag n = nextOp.tag;
            if (t == Tag.INSERT && n == Tag.EQUAL) {
                int prefixLen = Diff.commonPrefixLen(old, nextOp.oldIndex, nextOp.oldEnd(), neu, thisOp.newIndex,
                        thisOp.newEnd());
                if (prefixLen > 0) {
                    if (tagAt(pointer - 1) == Tag.EQUAL) {
                        ops.get(pointer - 1).growRight(prefixLen);
                    } else {
                        ops.add(pointer, DiffOp.equal(nextOp.oldIndex, thisOp.newIndex, prefixLen));
                        pointer++;
                    }
                    ops.get(pointer).shiftRight(prefixLen);
                    ops.get(pointer + 1).shrinkRight(prefixLen);
                    if (ops.get(pointer + 1).isEmpty()) {
                        ops.remove(pointer + 1);
                    }
                } else if (ops.get(pointer + 1).isEmpty()) {
                    ops.remove(pointer + 1);
                } else {
                    break;
                }
            } else if (t == Tag.DELETE && n == Tag.EQUAL) {
                if (tagAt(pointer + 2) != Tag.DELETE) {
                    break;
                }
                // similar compares this delete's old range with the equal run's new range here.
                int prefixLen = Diff.commonPrefixLen(old, thisOp.oldIndex, thisOp.oldEnd(), neu, nextOp.newIndex,
                        nextOp.newEnd());
                if (prefixLen > 0) {
                    if (tagAt(pointer - 1) == Tag.EQUAL) {
                        ops.get(pointer - 1).growRight(prefixLen);
                    } else {
                        ops.add(pointer, DiffOp.equal(thisOp.oldIndex, thisOp.newIndex, prefixLen));
                        pointer++;
                    }
                    ops.get(pointer).shiftRight(prefixLen);
                    ops.get(pointer + 1).shrinkRight(prefixLen);
                    if (ops.get(pointer + 1).isEmpty()) {
                        ops.remove(pointer + 1);
                    }
                } else if (ops.get(pointer + 1).isEmpty()) {
                    ops.remove(pointer + 1);
                } else {
                    break;
                }
            } else if ((t == Tag.INSERT && n == Tag.DELETE)
                    || (t == Tag.DELETE && n == Tag.INSERT)) {
                swapAdjacentInsertDelete(pointer);
                pointer++;
            } else if (t == Tag.INSERT && n == Tag.INSERT) {
                ops.get(pointer).growRight(nextOp.newLen);
                ops.remove(pointer + 1);
            } else if (t == Tag.DELETE && n == Tag.DELETE) {
                ops.get(pointer).growRight(nextOp.oldLen);
                ops.remove(pointer + 1);
            } else {
                throw new IllegalStateException("unexpected tag");
            }
        }
        return pointer;
    }
}
