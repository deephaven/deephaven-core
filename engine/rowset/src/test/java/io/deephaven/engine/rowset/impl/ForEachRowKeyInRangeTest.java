//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.rowset.impl;

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests {@link RowSetUtils#forEachRowKeyInRange}, with blocks small enough that a range spans several of them.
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
        assertTrue(RowSetUtils.forEachRowKeyInRange(first, last, BLOCK, keys::add));
        assertEquals(expected, keys);

        keys.clear();
        assertTrue(RowSetUtils.forEachRowKeyInRange(first, last, keys::add));
        assertEquals(expected, keys);

        // Refuse each key in turn: nothing after it is visited, whichever block it falls in.
        for (int accepted = 0; accepted < count; ++accepted) {
            final int stopAt = accepted + 1;
            keys.clear();
            assertFalse(RowSetUtils.forEachRowKeyInRange(first, last, BLOCK, k -> {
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
}
