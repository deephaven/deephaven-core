//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.rowset.impl;

import io.deephaven.engine.rowset.RowSet;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static io.deephaven.engine.rowset.impl.RowSetTestCommon.rspOf;
import static io.deephaven.engine.rowset.impl.RowSetTestCommon.singleRangeOf;
import static io.deephaven.engine.rowset.impl.RowSetTestCommon.sortedRangesOf;
import static org.junit.Assert.assertEquals;

/**
 * Stepping a {@link RowSet.SearchIterator} after {@link RowSet.SearchIterator#binarySearchValue}: {@code nextLong()}
 * returns the key that follows the one the search returned, that key becomes the current value, and a later search
 * continues from it. The sort listener's placement of runs of added rows relies on this. Row sets cover a single range,
 * sorted ranges and RSP, with and without {@link RowSetUtils#GALLOP_SEARCH}.
 */
public class SearchThenStepTest {
    private static final long BASE = 1L << 30;

    private boolean savedGallopSearch;

    @Before
    public void setUp() {
        savedGallopSearch = RowSetUtils.GALLOP_SEARCH;
    }

    @After
    public void tearDown() {
        RowSetUtils.GALLOP_SEARCH = savedGallopSearch;
    }

    @Test
    public void testBinary() {
        checkAll(false);
    }

    @Test
    public void testGallop() {
        checkAll(true);
    }

    private static void checkAll(final boolean gallop) {
        RowSetUtils.GALLOP_SEARCH = gallop;
        final Random random = new Random(0x57E9);
        for (int trial = 0; trial < 300; ++trial) {
            final int numRanges = 1 + random.nextInt(40);
            final long[][] ranges = new long[numRanges][];
            long next = BASE + random.nextInt(1 << 16);
            for (int ii = 0; ii < numRanges; ++ii) {
                final long start = next + 1 + random.nextInt(1 << random.nextInt(18));
                final long end = start + random.nextInt(1 << random.nextInt(7));
                ranges[ii] = new long[] {start, end};
                next = end + 1;
            }
            final List<RowSet> rowSets = new ArrayList<>();
            rowSets.add(rspOf(ranges));
            rowSets.add(sortedRangesOf(ranges));
            rowSets.add(singleRangeOf(ranges[0][0], ranges[0][1] + random.nextInt(2000)));
            for (final RowSet rowSet : rowSets) {
                checkRowSet(rowSet, random);
            }
        }
    }

    /**
     * Search for ascending targets with one iterator, stepping once after every search that finds a key, as the sort
     * listener does.
     */
    private static void checkRowSet(final RowSet rowSet, final Random random) {
        final long[] keys = new long[rowSet.intSize()];
        rowSet.toRowKeyArray(keys);
        final String description = rowSet.getClass().getSimpleName() + " of " + keys.length + " keys from " + keys[0];
        try (final RowSet.SearchIterator iterator = rowSet.searchIterator()) {
            // The first target is sometimes below every key, which leaves the iterator on the first key.
            long target = keys[0] - 2 + random.nextInt(6);
            while (true) {
                final long finalTarget = target;
                final RowSet.TargetComparator comp =
                        (final long rKey, final int dir) -> Long.compare(finalTarget, rKey) * dir;
                final long found = iterator.binarySearchValue(comp, 1);
                final int position = Arrays.binarySearch(keys, target);
                final int index = position >= 0 ? position : -position - 2;
                if (index < 0) {
                    assertEquals(description + ", target " + target, -1, found);
                    target = keys[0] + random.nextInt(4);
                    continue;
                }
                assertEquals(description + ", target " + target, keys[index], found);
                assertEquals(description + ", current after search for " + target, keys[index],
                        iterator.currentValue());
                final boolean more = index + 1 < keys.length;
                assertEquals(description + ", hasNext after search for " + target, more, iterator.hasNext());
                if (!more) {
                    break;
                }
                assertEquals(description + ", next after search for " + target, keys[index + 1], iterator.nextLong());
                assertEquals(description + ", current after next", keys[index + 1], iterator.currentValue());
                // The next search starts at or after the key just stepped to, and may skip any number of keys.
                target = keys[index + 1] + (random.nextBoolean() ? random.nextInt(4) : random.nextInt(1 << 12));
            }
        }
    }
}
