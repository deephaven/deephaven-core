//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.rowset.impl;

import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.WritableRowSet;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static io.deephaven.engine.rowset.impl.RowSetTestCommon.rspOf;
import static io.deephaven.engine.rowset.impl.rsp.RspArray.BLOCK_SIZE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests {@link RowSetUtils#forEachRowKeyInRange}, mostly with blocks small enough that a range spans several of them,
 * and the equivalent loops over the full block spans of an RSP row set.
 */
public class ForEachRowKeyInRangeTest {

    private static final int BLOCK = 4;

    private static List<Long> expected(final long first, final long count) {
        final List<Long> keys = new ArrayList<>();
        for (long ii = 0; ii < count; ++ii) {
            keys.add(first + ii);
        }
        return keys;
    }

    private static void check(final long first, final int count) {
        final long last = first + (count - 1);
        final List<Long> expected = expected(first, count);

        final List<Long> keys = new ArrayList<>();
        assertTrue(RowSetUtils.forEachRowKeyInBlocks(first, last, BLOCK, keys::add));
        assertEquals(expected, keys);

        keys.clear();
        assertTrue(RowSetUtils.forEachRowKeyInRange(first, last, keys::add));
        assertEquals(expected, keys);

        // Refuse each key in turn: nothing after it is visited, whichever block it falls in.
        for (int accepted = 0; accepted < count; ++accepted) {
            final int stopAt = accepted + 1;
            keys.clear();
            assertFalse(RowSetUtils.forEachRowKeyInBlocks(first, last, BLOCK, k -> {
                keys.add(k);
                return keys.size() < stopAt;
            }));
            assertEquals(expected.subList(0, stopAt), keys);

            keys.clear();
            assertFalse(RowSetUtils.forEachRowKeyInRange(first, last, k -> {
                keys.add(k);
                return keys.size() < stopAt;
            }));
            assertEquals(expected.subList(0, stopAt), keys);
        }
    }

    @Test
    public void testAroundBlockBoundaries() {
        for (int count = 1; count <= 3 * BLOCK + 1; ++count) {
            check(0, count);
            check(17, count);
            check(Integer.MAX_VALUE - 2L, count);
        }
    }

    @Test
    public void testEndsAtLastKey() {
        for (int count = 1; count <= 3 * BLOCK + 1; ++count) {
            check(Long.MAX_VALUE - count + 1, count);
        }
    }

    @Test
    public void testEmptyRange() {
        final List<Long> keys = new ArrayList<>();
        assertTrue(RowSetUtils.forEachRowKeyInRange(0, -1, keys::add));
        assertTrue(RowSetUtils.forEachRowKeyInRange(10, 9, keys::add));
        // The difference does not fit in an int, and its low 32 bits read as a positive count.
        assertTrue(RowSetUtils.forEachRowKeyInRange((1L << 32) + 10, 20, keys::add));
        assertTrue(RowSetUtils.forEachRowKeyInRange(Long.MAX_VALUE, 0, keys::add));
        assertEquals(List.of(), keys);
    }

    @Test
    public void testWholeKeySpaceStopsEarly() {
        final List<Long> keys = new ArrayList<>();
        assertFalse(RowSetUtils.forEachRowKeyInRange(0, Long.MAX_VALUE, k -> {
            keys.add(k);
            return keys.size() < 10;
        }));
        assertEquals(expected(0, 10), keys);
    }

    /** Crosses a block boundary at the block size used outside of tests. */
    @Test
    public void testDefaultBlockBoundary() {
        final long first = 7;
        // The first key is visited before the blocks, so this leaves one key for a second block.
        final long last = first + (1L << 30) + 1;
        final long[] next = {first};
        assertTrue(RowSetUtils.forEachRowKeyInRange(first, last, k -> k == next[0]++));
        assertEquals(last + 1, next[0]);
    }

    /** A slice that starts inside a full block span visits the rest of that span, then continues into the next span. */
    @Test(timeout = 60_000)
    public void testSliceContinuesPastFullBlockSpan() {
        final long firstSpanLast = 3L * BLOCK_SIZE - 1;
        final long secondSpanStart = 10L * BLOCK_SIZE;
        final long secondSpanLast = secondSpanStart + 5;
        for (final long offset : new long[] {1, BLOCK_SIZE, BLOCK_SIZE + 3, firstSpanLast}) {
            try (final WritableRowSet rowSet =
                    rspOf(new long[] {0, firstSpanLast}, new long[] {secondSpanStart, secondSpanLast});
                    final RowSequence slice = rowSet.getRowSequenceByPosition(offset, Long.MAX_VALUE)) {
                final long[] next = {offset};
                assertTrue(slice.forEachRowKey(k -> {
                    final boolean expected = k == next[0];
                    next[0] = k == firstSpanLast ? secondSpanStart : k + 1;
                    return expected;
                }));
                assertEquals(secondSpanLast + 1, next[0]);
            }
        }
    }

    /** A full block span visits its keys a block at a time, starting from any offset. */
    @Test(timeout = 60_000)
    public void testFullBlockSpans() {
        for (final long spanStart : new long[] {0, 5L * BLOCK_SIZE, Long.MAX_VALUE - 3L * BLOCK_SIZE + 1}) {
            final long spanLast = spanStart + (3L * BLOCK_SIZE - 1);
            try (final WritableRowSet rowSet = rspOf(new long[] {spanStart, spanLast})) {
                for (final long offset : new long[] {0, 1, BLOCK_SIZE - 1, BLOCK_SIZE, 2L * BLOCK_SIZE + 3,
                        3L * BLOCK_SIZE - 1}) {
                    try (final RowSequence slice = rowSet.getRowSequenceByPosition(offset, Long.MAX_VALUE)) {
                        checkVisits(slice, spanStart + offset, spanLast);
                    }
                }
                checkVisits(rowSet, spanStart, spanLast);
            }
        }
    }

    private static void checkVisits(final RowSequence rowSequence, final long first, final long last) {
        final long size = last - first + 1;
        final long[] visited = {0};
        assertTrue(rowSequence.forEachRowKey(k -> k == first + visited[0]++));
        assertEquals(size, visited[0]);

        // Stop at the first key, around the first block boundary, and at the last key.
        for (final long stopAfter : new long[] {1, BLOCK_SIZE, BLOCK_SIZE + 1, size}) {
            if (stopAfter > size) {
                continue;
            }
            visited[0] = 0;
            assertFalse(rowSequence.forEachRowKey(k -> ++visited[0] < stopAfter));
            assertEquals(stopAfter, visited[0]);
        }
    }
}
