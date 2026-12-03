package dev.intentapp.intentd.merge;

import java.util.ArrayList;
import java.util.List;

/**
 * Port of {@code similar::algorithms::DiffHook} and the hooks the Myers capture
 * path stacks.
 */
interface DiffHook {
    default void equal(int oldIndex, int newIndex, int len) {}

    default void delete(int oldIndex, int oldLen, int newIndex) {}

    default void insert(int oldIndex, int newIndex, int newLen) {}

    default void replace(int oldIndex, int oldLen, int newIndex,
                         int newLen) {
        delete(oldIndex, oldLen, newIndex);
        insert(oldIndex, newIndex, newLen);
    }

    default void finish() {}

    /** {@code similar::algorithms::Capture}. */
    final class Capture implements DiffHook {
        final List<DiffOp> ops = new ArrayList<>();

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
        public void replace(int oldIndex, int oldLen, int newIndex,
                            int newLen) {
            ops.add(DiffOp.replace(oldIndex, oldLen, newIndex, newLen));
        }
    }

    /**
     * {@code similar::algorithms::Replace}: joins an adjacent delete and insert
     * into a replace. Like the original, a direct {@code replace} call flushes
     * only the pending equal run.
     */
    final class Replace implements DiffHook {
        private final DiffHook d;
        private int[] del;
        private int[] ins;
        private int[] eq;

        Replace(DiffHook d) {
            this.d = d;
        }

        private void flushEq() {
            if (eq != null) {
                int[] e = eq;
                eq = null;
                d.equal(e[0], e[1], e[2]);
            }
        }

        private void flushDelIns() {
            if (del != null) {
                int[] dl = del;
                del = null;
                if (ins != null) {
                    int[] in = ins;
                    ins = null;
                    d.replace(dl[0], dl[1], in[1], in[2]);
                } else {
                    d.delete(dl[0], dl[1], dl[2]);
                }
            } else if (ins != null) {
                int[] in = ins;
                ins = null;
                d.insert(in[0], in[1], in[2]);
            }
        }

        @Override
        public void equal(int oldIndex, int newIndex, int len) {
            flushDelIns();
            eq = eq != null ? new int[] {eq[0], eq[1], eq[2] + len} : new int[] {oldIndex, newIndex, len};
        }

        @Override
        public void delete(int oldIndex, int oldLen, int newIndex) {
            flushEq();
            del = del != null ? new int[] {del[0], del[1] + oldLen, del[2]} : new int[] {oldIndex, oldLen, newIndex};
        }

        @Override
        public void insert(int oldIndex, int newIndex, int newLen) {
            flushEq();
            ins = ins != null ? new int[] {ins[0], ins[1], newLen + ins[2]} : new int[] {oldIndex, newIndex, newLen};
        }

        @Override
        public void replace(int oldIndex, int oldLen, int newIndex,
                            int newLen) {
            flushEq();
            d.replace(oldIndex, oldLen, newIndex, newLen);
        }

        @Override
        public void finish() {
            flushEq();
            flushDelIns();
            d.finish();
        }
    }
}
