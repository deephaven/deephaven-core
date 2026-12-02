//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
// ****** AUTO-GENERATED CLASS - DO NOT EDIT MANUALLY
// ****** Run GenerateMegaMergeKernels or ./gradlew generateMegaMergeKernels to regenerate
//
// @formatter:off
package io.deephaven.engine.table.impl.sort.megamerge;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.IntChunk;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.ObjectChunk;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.Indices;
import io.deephaven.engine.table.WritableColumnSource;
import io.deephaven.engine.table.impl.sort.MultiColumnMegaMergeKernel;
import io.deephaven.engine.table.impl.sort.timsort.TimsortUtils;
import io.deephaven.engine.table.impl.sources.IntegerArraySource;
import io.deephaven.engine.table.impl.sources.LongArraySource;
import io.deephaven.engine.table.impl.sources.ObjectArraySource;
import io.deephaven.util.compare.IntComparisons;
import io.deephaven.util.compare.ObjectComparisons;
import java.lang.Object;
import java.lang.Override;
import java.lang.SuppressWarnings;
import java.lang.UnsupportedOperationException;

/**
 * Merges a sorted chunk of rows into a sorted run of rows, ordered by the columns (Int ascending, Object descending) in
 * turn, moving the parallel long row keys with their values.
 */
public class IntObjectDescLongMegaMergeKernel {
    private IntObjectDescLongMegaMergeKernel() {
        throw new UnsupportedOperationException();
    }

    @SuppressWarnings("unchecked")
    public static <ATTR extends Any, KEY_INDICES extends Indices> IntObjectDescLongMegaMergeKernelContext<ATTR, KEY_INDICES> createContext(
            ) {
        return IntObjectDescLongMegaMergeKernelContext.INSTANCE;
    }

    public static <ATTR extends Any, KEY_INDICES extends Indices> void merge(
            LongArraySource destinationKeys, IntegerArraySource destinationValues0,
            ObjectArraySource<Object> destinationValues1, long destinationOffset,
            long destinationSize, LongChunk<KEY_INDICES> keysChunk, IntChunk<ATTR> valuesChunk0,
            ObjectChunk<Object, ATTR> valuesChunk1) {
        destinationKeys.ensureCapacity(destinationOffset + destinationSize + keysChunk.size(), false);
        destinationValues0.ensureCapacity(destinationOffset + destinationSize + valuesChunk0.size(), false);
        destinationValues1.ensureCapacity(destinationOffset + destinationSize + valuesChunk1.size(), false);
        // find the location of run2[0] in run1
        final int run2lo0 = valuesChunk0.get(0);
        final Object run2lo1 = valuesChunk1.get(0);
        final long mergeStartPosition = upperBound(destinationValues0, destinationValues1, destinationOffset, destinationOffset + destinationSize, run2lo0, run2lo1);
        if (mergeStartPosition == destinationOffset + destinationSize) {
            copyChunkToDest(keysChunk, valuesChunk0, valuesChunk1, destinationKeys, destinationValues0, destinationValues1, 0, destinationSize + destinationOffset, valuesChunk0.size());
            return;
        }
        final long mergeLength = destinationSize + valuesChunk0.size();
        long destCursor = destinationOffset + destinationSize - 1;
        int chunkCursor = keysChunk.size() - 1;
        int destValue0 = destinationValues0.getUnsafe(destCursor);
        Object destValue1 = destinationValues1.getUnsafe(destCursor);
        int chunkValue0 = valuesChunk0.get(chunkCursor);
        Object chunkValue1 = valuesChunk1.get(chunkCursor);
        final long mergeEnd = destinationOffset + mergeLength;
        long ii = mergeEnd - 1;
        int minGallop = TimsortUtils.INITIAL_GALLOP;
        no_data_left: while (ii >= mergeStartPosition) {
            int destWins = 0;
            int chunkWins = 0;
            if (minGallop < 2) {
                minGallop = 2;
            }
            while (destWins < minGallop && chunkWins < minGallop) {
                if (geq(chunkValue0, chunkValue1, destValue0, destValue1)) {
                    destinationValues0.set(ii, chunkValue0);
                    destinationValues1.set(ii, chunkValue1);
                    destinationKeys.set(ii--, keysChunk.get(chunkCursor));
                    if (--chunkCursor < 0) {
                        break no_data_left;
                    }
                    chunkValue0 = valuesChunk0.get(chunkCursor);
                    chunkValue1 = valuesChunk1.get(chunkCursor);
                    chunkWins++;
                    destWins = 0;
                } else {
                    destinationValues0.set(ii, destValue0);
                    destinationValues1.set(ii, destValue1);
                    destinationKeys.set(ii--, destinationKeys.getLong(destCursor));
                    if (--destCursor < mergeStartPosition) {
                        break no_data_left;
                    }
                    destValue0 = destinationValues0.getUnsafe(destCursor);
                    destValue1 = destinationValues1.getUnsafe(destCursor);
                    destWins++;
                    chunkWins = 0;
                }
            }
            // we are in galloping mode now, if we had run out of data then we should have already bailed out to
            // no_data_left
            while (ii >= mergeStartPosition) {
                // if we had a lot of things from run2, we take the next thing from run1 then find it in run2
                final int copyUntil2 = gallopBackward(valuesChunk0, valuesChunk1, 0, chunkCursor, destValue0, destValue1, true);
                final int gallopLength2 = chunkCursor - copyUntil2 + 1;
                if (gallopLength2 > 1) {
                    copyChunkToDest(keysChunk, valuesChunk0, valuesChunk1, destinationKeys, destinationValues0, destinationValues1, copyUntil2, ii - gallopLength2 + 1, gallopLength2);
                    chunkCursor -= gallopLength2;
                    ii -= gallopLength2;
                    if (chunkCursor < 0) {
                        break no_data_left;
                    }
                    chunkValue0 = valuesChunk0.get(chunkCursor);
                    chunkValue1 = valuesChunk1.get(chunkCursor);
                    minGallop--;
                }
                // if we had a lot of things from run1, we take the next thing from run2 and then find it in run1
                final long copyUntil1 = gallopBackward(destinationValues0, destinationValues1, mergeStartPosition, destCursor, chunkValue0, chunkValue1, false);
                final long gallopLength1 = destCursor - copyUntil1 + 1;
                if (gallopLength1 > 1) {
                    moveInDest(destinationKeys, destinationValues0, destinationValues1, copyUntil1, ii - gallopLength1 + 1, gallopLength1);
                    destCursor -= gallopLength1;
                    ii -= gallopLength1;
                    if (destCursor < mergeStartPosition) {
                        break no_data_left;
                    }
                    destValue0 = destinationValues0.getUnsafe(destCursor);
                    destValue1 = destinationValues1.getUnsafe(destCursor);
                    minGallop--;
                }
                if (gallopLength1 < TimsortUtils.INITIAL_GALLOP && gallopLength2 < TimsortUtils.INITIAL_GALLOP) {
                    // undo the possible subtraction from above
                    minGallop += 2;
                    break;
                }
            }
        }
        if (chunkCursor >= 0) {
            copyChunkToDest(keysChunk, valuesChunk0, valuesChunk1, destinationKeys, destinationValues0, destinationValues1, 0, ii - chunkCursor, chunkCursor + 1);
        }
    }

    @SuppressWarnings("rawtypes")
    private static <ATTR extends Any, KEY_INDICES extends Indices> void copyChunkToDest(
            LongChunk<KEY_INDICES> keysChunk, IntChunk<ATTR> valuesChunk0,
            ObjectChunk<Object, ATTR> valuesChunk1, LongArraySource destinationKeys,
            IntegerArraySource destinationValues0, ObjectArraySource<Object> destinationValues1,
            int sourceStart, long destStart, int length) {
        destinationValues0.copyFromChunk(destStart, length, (IntChunk) valuesChunk0, sourceStart);
        destinationValues1.copyFromChunk(destStart, length, (ObjectChunk) valuesChunk1, sourceStart);
        destinationKeys.copyFromChunk(destStart, length, keysChunk, sourceStart);
    }

    private static void moveInDest(LongArraySource destinationKeys,
            IntegerArraySource destinationValues0, ObjectArraySource<Object> destinationValues1,
            long sourceStart, long destStart, long length) {
        destinationKeys.move(sourceStart, destStart, length);
        destinationValues0.move(sourceStart, destStart, length);
        destinationValues1.move(sourceStart, destStart, length);
    }

    private static int doComparison0(int lhs, int rhs) {
        return IntComparisons.compare(lhs, rhs);
    }

    private static int doComparison1(Object lhs, Object rhs) {
        // note that this is a descending column, thus the comparisons here are backwards
        return ObjectComparisons.compare(rhs, lhs);
    }

    private static int doComparison(int lhs0, Object lhs1, int rhs0, Object rhs1) {
        final int comparison0 = doComparison0(lhs0, rhs0);
        if (comparison0 != 0) {
            return comparison0;
        }
        return doComparison1(lhs1, rhs1);
    }

    private static int compareAt(IntegerArraySource values0, ObjectArraySource<Object> values1,
            long position, int searchValue0, Object searchValue1) {
        final int comparison0 = doComparison0(values0.getUnsafe(position), searchValue0);
        if (comparison0 != 0) {
            return comparison0;
        }
        return doComparison1(values1.getUnsafe(position), searchValue1);
    }

    private static int compareAt(IntChunk<?> values0, ObjectChunk<Object, ?> values1, int position,
            int searchValue0, Object searchValue1) {
        final int comparison0 = doComparison0(values0.get(position), searchValue0);
        if (comparison0 != 0) {
            return comparison0;
        }
        return doComparison1(values1.get(position), searchValue1);
    }

    private static boolean geq(int lhs0, Object lhs1, int rhs0, Object rhs1) {
        return doComparison(lhs0, lhs1, rhs0, rhs1) >= 0;
    }

    /**
     * When we binary search in run 1, we must identify a position for the search value that is <em>after</em> our test
     * values, because the values from run 2 may never be inserted before an equal value from run 1.
     *
     * @param lo the inclusive lower bound of the search
     * @param hi the exclusive upper bound of the search
     * @return the position of the first element that is > searchValue, or hi if there is no such element
     */
    private static long upperBound(IntegerArraySource values0, ObjectArraySource<Object> values1,
            long lo, long hi, int searchValue0, Object searchValue1) {
        return bound(values0, values1, lo, hi, searchValue0, searchValue1, false);
    }

    private static long bound(IntegerArraySource valuesToSort0,
            ObjectArraySource<Object> valuesToSort1, long lo, long hi, int searchValue0,
            Object searchValue1, @SuppressWarnings("SameParameterValue") final boolean lower) {
        // lt or leq
        final int compareLimit = lower ? -1 : 0;
        while (lo < hi) {
            final long mid = (lo + hi) >>> 1;
            final boolean moveLo = compareAt(valuesToSort0, valuesToSort1, mid, searchValue0, searchValue1) <= compareLimit;
            if (moveLo) {
                // For bound, (testValue OP searchValue) means that the result somewhere later than 'mid' [OP=lt or leq]
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    /**
     * Returns {@code bound(valuesToSort, lo, hi, searchValue, lower)}, probing hi - 1, hi - 2, hi - 4, hi - 8, ...
     * before the binary search, so the number of comparisons is logarithmic in the distance from the result to hi.
     * <p>
     * The search in run 1 passes lower = false, as values from run 2 may never be inserted before an equal value from
     * run 1.
     */
    private static long gallopBackward(IntegerArraySource valuesToSort0,
            ObjectArraySource<Object> valuesToSort1, long lo, long hi, int searchValue0,
            Object searchValue1, @SuppressWarnings("SameParameterValue") final boolean lower) {
        // lt or leq
        final int compareLimit = lower ? -1 : 0;
        final long maxDistance = hi - lo;
        // every element at or after searchHi is after the result
        long searchHi = hi;
        long distance = 0;
        while (distance < maxDistance && compareAt(valuesToSort0, valuesToSort1, hi - 1 - distance, searchValue0, searchValue1) > compareLimit) {
            searchHi = hi - 1 - distance;
            distance = distance < (maxDistance >> 1) ? (distance << 1) + 1 : maxDistance;
        }
        return bound(valuesToSort0, valuesToSort1, hi - distance, searchHi, searchValue0, searchValue1, lower);
    }

    /**
     * Returns {@code bound(valuesToSort, lo, hi, searchValue, lower)}, probing hi - 1, hi - 2, hi - 4, hi - 8, ...
     * before the binary search, so the number of comparisons is logarithmic in the distance from the result to hi.
     * <p>
     * The search in run 2 passes lower = true, as values from run 1 may never be inserted after an equal value from run
     * 2.
     */
    private static int gallopBackward(IntChunk<?> valuesToSort0,
            ObjectChunk<Object, ?> valuesToSort1, @SuppressWarnings("SameParameterValue") int lo,
            int hi, int searchValue0, Object searchValue1,
            @SuppressWarnings("SameParameterValue") final boolean lower) {
        // lt or leq
        final int compareLimit = lower ? -1 : 0;
        final int maxDistance = hi - lo;
        // every element at or after searchHi is after the result
        int searchHi = hi;
        int distance = 0;
        while (distance < maxDistance && compareAt(valuesToSort0, valuesToSort1, hi - 1 - distance, searchValue0, searchValue1) > compareLimit) {
            searchHi = hi - 1 - distance;
            distance = distance < (maxDistance >> 1) ? (distance << 1) + 1 : maxDistance;
        }
        return bound(valuesToSort0, valuesToSort1, hi - distance, searchHi, searchValue0, searchValue1, lower);
    }

    private static int bound(IntChunk<?> valuesToSort0, ObjectChunk<Object, ?> valuesToSort1,
            int lo, int hi, int searchValue0, Object searchValue1,
            @SuppressWarnings("SameParameterValue") final boolean lower) {
        // lt or leq
        final int compareLimit = lower ? -1 : 0;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final boolean moveLo = compareAt(valuesToSort0, valuesToSort1, mid, searchValue0, searchValue1) <= compareLimit;
            if (moveLo) {
                // For bound, (testValue OP searchValue) means that the result somewhere later than 'mid' [OP=lt or leq]
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    public static class IntObjectDescLongMegaMergeKernelContext<ATTR extends Any, KEY_INDICES extends Indices> implements MultiColumnMegaMergeKernel<ATTR, KEY_INDICES> {
        @SuppressWarnings("rawtypes")
        private static final IntObjectDescLongMegaMergeKernelContext INSTANCE = new IntObjectDescLongMegaMergeKernelContext();

        @Override
        @SuppressWarnings("unchecked")
        public void merge(LongArraySource destinationKeys,
                WritableColumnSource<?>[] destinationValues, long destinationOffset,
                long destinationSize, LongChunk<KEY_INDICES> keysToMerge,
                Chunk<ATTR>[] valuesToMerge) {
            IntObjectDescLongMegaMergeKernel.merge(destinationKeys, (IntegerArraySource) destinationValues[0], (ObjectArraySource<Object>) destinationValues[1], destinationOffset, destinationSize, keysToMerge, valuesToMerge[0].asIntChunk(), valuesToMerge[1].asObjectChunk());
        }
    }
}
