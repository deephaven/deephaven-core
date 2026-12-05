//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.sort.timsort;

public class TimsortUtils {
    /**
     * The initial setting for the number of consecutive values taken from either run1 or run2 before we switch to
     * galloping mode.
     */
    public static final int INITIAL_GALLOP = 7;

    /**
     * The galloping insertion sort of the Object, comparator and Object-keyed indirect kernels moves a stretch of at
     * least this many elements with copyFromChunk, and a shorter stretch with a loop.
     */
    public static final int INSERTION_COPY_SHIFT = 8;

    /**
     * Given a length of our input, we should pick a number that is between 32 and 64; ideally such that (length / run)
     * is just under 2^n &lt; length, but only by a little bit.
     *
     * Take the six most significant bits of length; if the remaining bits have any ones, then add one.
     *
     * @param length the length of the values within a chunk to sort
     * @return the run length
     */
    public static int getRunLength(int length) {
        if (length <= 64) {
            return length;
        }

        final int clz = Integer.numberOfLeadingZeros(length);
        final int sixShift = (Integer.BYTES * 8) - (clz + 6);
        final int sixmsb = length >> sixShift;
        final int remainder = length & ~(sixmsb << sixShift);

        return sixmsb + (remainder == 0 ? 0 : 1);
    }
}
