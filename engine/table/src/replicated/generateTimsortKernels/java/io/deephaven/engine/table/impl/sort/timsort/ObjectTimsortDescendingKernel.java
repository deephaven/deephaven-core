//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
// ****** AUTO-GENERATED CLASS - DO NOT EDIT MANUALLY
// ****** Run GenerateTimsortKernels or ./gradlew generateTimsortKernels to regenerate
//
// @formatter:off
package io.deephaven.engine.table.impl.sort.timsort;

import io.deephaven.chunk.ObjectChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.engine.table.Context;
import io.deephaven.util.annotations.VisibleForTesting;
import io.deephaven.util.compare.ObjectComparisons;
import java.lang.Object;
import java.lang.UnsupportedOperationException;

/**
 * This implements a timsort kernel for Objects.
 * <p>
 * <a href="https://bugs.python.org/file4451/timsort.txt">bugs.python.org</a> and
 * <a href="https://en.wikipedia.org/wiki/Timsort">Wikipedia</a> do a decent job of describing the algorithm.
 */
public final class ObjectTimsortDescendingKernel {
    private ObjectTimsortDescendingKernel() {
        throw new UnsupportedOperationException();
    }

    public static <ATTR extends Any> ObjectSortKernelContext<ATTR> createContext(final int size) {
        return new ObjectSortKernelContext<>(size);
    }

    /**
     * Sort the values in valuesToSort.
     */
    public static <ATTR extends Any> void sort(ObjectSortKernelContext<ATTR> context,
            final WritableObjectChunk<Object, ATTR> valuesToSort) {
        timSort(context, valuesToSort, 0, valuesToSort.size());
    }

    private static <ATTR extends Any> void timSort(ObjectSortKernelContext<ATTR> context,
            WritableObjectChunk<Object, ATTR> valuesToSort, int offset, int length) {
        if (length <= 1) {
            return;
        }
        final int minRun = TimsortUtils.getRunLength(length);
        if (length <= minRun) {
            insertionSort(valuesToSort, offset, length, offset + 1);
            return;
        }
        // each sort starts galloping from the initial threshold, independent of earlier sorts with this context
        context.minGallop = TimsortUtils.INITIAL_GALLOP;
        context.runCount = 0;
        int startRun = offset;
        while (startRun < offset + length) {
            Object current = valuesToSort.get(startRun);
            // note that endrun is exclusive
            int endRun;
            final boolean descending;
            if (startRun + 1 == offset + length) {
                endRun = offset + length;
                descending = false;
            } else {
                Object next = valuesToSort.get(startRun + 1);
                endRun = startRun + 2;
                descending = gt(current, next);
                if (!descending) {
                    // search for a non-descending run
                    current = next;
                    while (endRun < offset + length && geq(next = valuesToSort.get(endRun), current)) {
                        current = next;
                        endRun++;
                    }
                } else {
                    // search for a strictly descending run; we can not have any equal values, or we will break the
                    // sort's stability guarantee
                    current = next;
                    while (endRun < offset + length && lt(next = valuesToSort.get(endRun), current)) {
                        current = next;
                        endRun++;
                    }
                }
            }
            final int foundLength = endRun - startRun;
            context.runStarts[context.runCount] = startRun;
            if (foundLength < minRun) {
                // increase the size of the run to the minimum run
                final int actualLength = Math.min(minRun, length - (startRun - offset));
                // keep the run already found, reversing a strictly descending one, and insert after it
                if (descending) {
                    for (int ii = 0; ii < foundLength / 2; ++ii) {
                        swap(valuesToSort, ii + startRun, endRun - ii - 1);
                    }
                }
                insertionSort(valuesToSort, startRun, actualLength, endRun);
                context.runLengths[context.runCount] = actualLength;
                startRun += actualLength;
            } else {
                if (descending) {
                    // reverse the current run
                    for (int ii = 0; ii < foundLength / 2; ++ii) {
                        swap(valuesToSort, ii + startRun, endRun - ii - 1);
                    }
                }
                // now an ascending run
                context.runLengths[context.runCount] = foundLength;
                startRun = endRun;
            }
            context.runCount++;
            // check the invariants at the top of the stack
            ensureMergeInvariants(context, valuesToSort);
        }
        while (context.runCount > 1) {
            final int length2 = context.runLengths[context.runCount - 1];
            final int start1 = context.runStarts[context.runCount - 2];
            final int length1 = context.runLengths[context.runCount - 2];
            merge(context, valuesToSort, start1, length1, length2);
            context.runStarts[context.runCount - 2] = start1;
            context.runLengths[context.runCount - 2] = length1 + length2;
            context.runCount--;
        }
    }

    private static int doComparison(Object lhs, Object rhs) {
        // note that this is a descending kernel, thus the comparisons here are backwards (e.g., the lt function is in terms of the sort direction, so is implemented by gt)
        return ObjectComparisons.compare(rhs, lhs);
    }

    @VisibleForTesting
    static boolean gt(Object lhs, Object rhs) {
        return doComparison(lhs, rhs) > 0;
    }

    @VisibleForTesting
    static boolean lt(Object lhs, Object rhs) {
        return doComparison(lhs, rhs) < 0;
    }

    @VisibleForTesting
    static boolean geq(Object lhs, Object rhs) {
        return doComparison(lhs, rhs) >= 0;
    }

    @VisibleForTesting
    static boolean leq(Object lhs, Object rhs) {
        return doComparison(lhs, rhs) <= 0;
    }

    /**
     * <p>
     * There are two merge invariants that we must preserve, quoting from Wikipedia:
     * <p>
     * Timsort is a stable sorting algorithm (order of elements with same key is kept) and strives to perform balanced
     * merges (a merge thus merges runs of similar sizes).
     * <p>
     * In order to achieve sorting stability, only consecutive runs are merged. Between two non-consecutive runs, there
     * can be an element with the same key inside the runs. Merging those two runs would change the order of equal keys.
     * Example of this situation ([] are ordered runs): [1 2 2] 1 4 2 [0 1 2]
     * <p>
     * In pursuit of balanced merges, Timsort considers three runs on the top of the stack, X, Y, Z, and maintains the
     * invariants:
     * <ul>
     * <li>|Z| &gt; |Y| + |X|</li>
     * <li>|Y| &gt; |X|</li>
     * </ul>
     * <p>
     * If any of these invariants is violated, Y is merged with the smaller of X or Z and the invariants are checked
     * again. Once the invariants hold, the search for a new run in the data can start. These invariants maintain merges
     * as being approximately balanced while maintaining a compromise between delaying merging for balance, exploiting
     * fresh occurrence of runs in cache memory and making merge decisions relatively simple.
     */
    private static <ATTR extends Any> void ensureMergeInvariants(
            ObjectSortKernelContext<ATTR> context, WritableObjectChunk<Object, ATTR> valuesToSort) {
        while (context.runCount > 1) {
            final int xIndex = context.runCount - 1;
            final int yIndex = context.runCount - 2;
            final int zIndex = context.runCount - 3;
            final int xLen = context.runLengths[xIndex];
            final int yLen = context.runLengths[yIndex];
            final int zLen = zIndex >= 0 ? context.runLengths[zIndex] : -1;
            final boolean xMerge;
            if (zLen >= 0 && (zLen <= yLen + xLen)) {
                // we must merge the smaller of the two
                xMerge = xLen < zLen;
            } else if (yLen < xLen) {
                // we must merge Y into X
                xMerge = true;
            } else {
                break;
            }
            final int yStart = context.runStarts[yIndex];
            final int xStart = context.runStarts[xIndex];
            if (xMerge) {
                // merge y and x
                merge(context, valuesToSort, yStart, yLen, xLen);
                // unchanged: context.runStarts[yStart];
                context.runLengths[yIndex] += xLen;
            } else {
                // merge y and z
                final int zStart = context.runStarts[zIndex];
                merge(context, valuesToSort, zStart, zLen, yLen);
                // unchanged: context.runStarts[zIndex];
                context.runLengths[zIndex] += yLen;
                context.runStarts[yIndex] = xStart;
                context.runLengths[yIndex] = xLen;
            }
            context.runCount--;
        }
    }

    private static <ATTR extends Any> void merge(ObjectSortKernelContext<ATTR> context,
            WritableObjectChunk<Object, ATTR> valuesToSort, int start1, int length1, int length2) {
        // we know that we can never have zero length runs, because there is a minimum run size enforced; and at the
        // end of an input, we won't create a zero-length run. When we merge runs, they only become bigger, thus
        // they'll never be empty. I'm being cheap about function calls and control flow here.
        // Assert.gtZero(length1, "length1");
        // Assert.gtZero(length2, "length2");
        final int start2 = start1 + length1;
        // find the location of run2[0] in run1
        final Object run2lo = valuesToSort.get(start2);
        final int mergeStartPosition = upperBound(valuesToSort, start1, start1 + length1, run2lo);
        if (mergeStartPosition == start1 + length1) {
            // these two runs are sorted already
            return;
        }
        // find the location of run1[length1 - 1] in run2
        final Object run1hi = valuesToSort.get(start1 + length1 - 1);
        final int mergeEndPosition = lowerBound(valuesToSort, start2, start2 + length2, run1hi);
        // figure out which of the two runs is now shorter
        final int remaining1 = start1 + length1 - mergeStartPosition;
        final int remaining2 = mergeEndPosition - start2;
        if (remaining1 < remaining2) {
            copyToTemporary(context, valuesToSort, mergeStartPosition, remaining1);
            // now we need to do the merge from temporary and remaining2 into remaining1 (so start at the front,
            // because we've preserved all the values of run1
            frontMerge(context, valuesToSort, mergeStartPosition, start2, remaining2);
        } else {
            copyToTemporary(context, valuesToSort, start2, remaining2);
            // now we need to do the merge from temporary and remaining1 into the remaining two area (so start at the
            // back, because we've preserved all the values of run2)
            backMerge(context, valuesToSort, mergeStartPosition, remaining1);
        }
    }

    /**
     * Merge context temporary and run2 between mergeStartPosition and length2 (which is not the full run length, but
     * the length of things we might need to merge.
     */
    private static <ATTR extends Any> void frontMerge(ObjectSortKernelContext<ATTR> context,
            WritableObjectChunk<Object, ATTR> valuesToSort, final int mergeStartPosition,
            final int start2, final int length2) {
        int tempCursor = 0;
        int run2Cursor = start2;
        final int run1size = context.temporaryValues.size();
        int ii;
        final int mergeEndExclusive = start2 + length2;
        Object val1 = context.temporaryValues.get(tempCursor);
        Object val2 = valuesToSort.get(run2Cursor);
        ii = mergeStartPosition;
        nodataleft: while (ii < mergeEndExclusive) {
            int run1wins = 0;
            int run2wins = 0;
            if (context.minGallop < 2) {
                context.minGallop = 2;
            }
            while (run1wins < context.minGallop && run2wins < context.minGallop) {
                if (leq(val1, val2)) {
                    valuesToSort.set(ii++, val1);
                    if (++tempCursor == run1size) {
                        break nodataleft;
                    }
                    val1 = context.temporaryValues.get(tempCursor);
                    run1wins++;
                    run2wins = 0;
                } else {
                    valuesToSort.set(ii++, val2);
                    if (++run2Cursor == mergeEndExclusive) {
                        break nodataleft;
                    }
                    val2 = valuesToSort.get(run2Cursor);
                    run2wins++;
                    run1wins = 0;
                }
            }
            // we are in galloping mode now, if we had run out of data then we should have already bailed out to
            // nodataleft
            while (ii < mergeEndExclusive) {
                // if we had a lot of things from run1, we take the next thing from run2 then find it in run1
                final int copyUntil1 = gallopForward(context.temporaryValues, tempCursor, run1size, val2, false);
                final int gallopLength1 = copyUntil1 - tempCursor;
                if (gallopLength1 > 0) {
                    copyToChunk(context.temporaryValues, valuesToSort, tempCursor, ii, gallopLength1);
                    tempCursor += gallopLength1;
                    ii += gallopLength1;
                    if (tempCursor == run1size) {
                        break nodataleft;
                    }
                    val1 = context.temporaryValues.get(tempCursor);
                    context.minGallop--;
                }
                // if we had a lot of things from run2, we take the next thing from run1 and then find it in run2
                final int copyUntil2 = gallopForward(valuesToSort, run2Cursor, mergeEndExclusive, val1, true);
                final int gallopLength2 = copyUntil2 - run2Cursor;
                if (gallopLength2 > 0) {
                    copyToChunk(valuesToSort, valuesToSort, run2Cursor, ii, gallopLength2);
                    run2Cursor += gallopLength2;
                    ii += gallopLength2;
                    if (run2Cursor == mergeEndExclusive) {
                        break nodataleft;
                    }
                    val2 = valuesToSort.get(run2Cursor);
                    context.minGallop--;
                }
                if (gallopLength1 < TimsortUtils.INITIAL_GALLOP && gallopLength2 < TimsortUtils.INITIAL_GALLOP) {
                    // undo the possible subtraction from above
                    context.minGallop += 2;
                    break;
                }
            }
        }
        while (tempCursor < run1size) {
            valuesToSort.set(ii, context.temporaryValues.get(tempCursor));
            tempCursor++;
            ii++;
        }
    }

    /**
     * Merge context temporary and run1 between mergeStartPosition + length1 + temporary.length
     */
    private static <ATTR extends Any> void backMerge(ObjectSortKernelContext<ATTR> context,
            WritableObjectChunk<Object, ATTR> valuesToSort, final int mergeStartPosition,
            final int length1) {
        final int run1End = mergeStartPosition + length1;
        int run1Cursor = run1End - 1;
        int tempCursor = context.temporaryValues.size() - 1;
        final int mergeLength = context.temporaryValues.size() + length1;
        int ii;
        Object val1 = valuesToSort.get(run1Cursor);
        Object val2 = context.temporaryValues.get(tempCursor);
        final int mergeEnd = mergeStartPosition + mergeLength;
        ii = mergeEnd - 1;
        nodataleft: while (ii >= mergeStartPosition) {
            int run1wins = 0;
            int run2wins = 0;
            if (context.minGallop < 2) {
                context.minGallop = 2;
            }
            while (run1wins < context.minGallop && run2wins < context.minGallop) {
                if (geq(val2, val1)) {
                    valuesToSort.set(ii--, val2);
                    if (--tempCursor < 0) {
                        break nodataleft;
                    }
                    val2 = context.temporaryValues.get(tempCursor);
                    run2wins++;
                    run1wins = 0;
                } else {
                    valuesToSort.set(ii--, val1);
                    if (--run1Cursor < mergeStartPosition) {
                        break nodataleft;
                    }
                    val1 = valuesToSort.get(run1Cursor);
                    run1wins++;
                    run2wins = 0;
                }
            }
            // we are in galloping mode now, if we had run out of data then we should have already bailed out to
            // nodataleft
            while (ii >= mergeStartPosition) {
                // if we had a lot of things from run2, we take the next thing from run1 then find it in run2
                final int copyUntil2 = gallopBackward(context.temporaryValues, 0, tempCursor + 1, val1, true);
                final int gallopLength2 = tempCursor - copyUntil2 + 1;
                if (gallopLength2 > 0) {
                    copyToChunk(context.temporaryValues, valuesToSort, copyUntil2, ii - gallopLength2 + 1, gallopLength2);
                    tempCursor -= gallopLength2;
                    ii -= gallopLength2;
                    if (tempCursor < 0) {
                        break nodataleft;
                    }
                    val2 = context.temporaryValues.get(tempCursor);
                    context.minGallop--;
                }
                // if we had a lot of things from run1, we take the next thing from run2 and then find it in run1
                final int copyUntil1 = gallopBackward(valuesToSort, mergeStartPosition, run1Cursor + 1, val2, false);
                final int gallopLength1 = run1Cursor - copyUntil1 + 1;
                if (gallopLength1 > 0) {
                    copyToChunk(valuesToSort, valuesToSort, copyUntil1, ii - gallopLength1 + 1, gallopLength1);
                    run1Cursor -= gallopLength1;
                    ii -= gallopLength1;
                    if (run1Cursor < mergeStartPosition) {
                        break nodataleft;
                    }
                    val1 = valuesToSort.get(run1Cursor);
                    context.minGallop--;
                }
                if (gallopLength1 < TimsortUtils.INITIAL_GALLOP && gallopLength2 < TimsortUtils.INITIAL_GALLOP) {
                    // undo the possible subtraction from above
                    context.minGallop += 2;
                    break;
                }
            }
        }
        while (tempCursor >= 0) {
            valuesToSort.set(ii, context.temporaryValues.get(tempCursor));
            tempCursor--;
            ii--;
        }
    }

    private static <ATTR extends Any> void copyToTemporary(ObjectSortKernelContext<ATTR> context,
            WritableObjectChunk<Object, ATTR> valuesToSort, int mergeStartPosition,
            int remaining1) {
        context.temporaryValues.setSize(remaining1);
        context.temporaryValues.copyFromChunk(valuesToSort, mergeStartPosition, 0, remaining1);
    }

    private static <ATTR extends Any> void copyToChunk(ObjectChunk<Object, ATTR> valuesSource,
            WritableObjectChunk<Object, ATTR> valuesDest, int sourceStart, int destStart,
            int length) {
        valuesDest.copyFromChunk(valuesSource, sourceStart, destStart, length);
    }

    private static int upperBound(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue) {
        // when we binary search in 1, we must identify a position for search value that is *after* our test values;
        // because the values from run 2 may never be inserted before an equal value from run 1
        // 
        // lo is inclusive, hi is exclusive
        // 
        // returns the position of the first element that is > searchValue or hi if there is no such element
        return bound(valuesToSort, lo, hi, searchValue, false);
    }

    private static int lowerBound(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue) {
        // when we binary search in 2, we must identify a position for search value that is *before* our test values;
        // because the values from run 1 may never be inserted after an equal value from run 2
        return bound(valuesToSort, lo, hi, searchValue, true);
    }

    private static int bound(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue, final boolean lower) {
        // lt or leq
        final int compareLimit = lower ? -1 : 0;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final Object testValue = valuesToSort.get(mid);
            final boolean moveLo = doComparison(testValue, searchValue) <= compareLimit;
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
     * Returns bound(valuesToSort, lo, hi, searchValue, lower), probing lo, lo + 1, lo + 3, lo + 7, ... before the binary
     * search, so the number of comparisons is logarithmic in the distance from lo to the result.
     */
    private static int gallopForward(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue, final boolean lower) {
        // lt or leq
        final int compareLimit = lower ? -1 : 0;
        final int maxDistance = hi - lo;
        // every element before searchLo is before the result
        int searchLo = lo;
        int distance = 0;
        while (distance < maxDistance && doComparison(valuesToSort.get(lo + distance), searchValue) <= compareLimit) {
            searchLo = lo + distance + 1;
            distance = distance < (maxDistance >> 1) ? (distance << 1) + 1 : maxDistance;
        }
        return bound(valuesToSort, searchLo, lo + distance, searchValue, lower);
    }

    /**
     * Returns bound(valuesToSort, lo, hi, searchValue, lower), probing hi - 1, hi - 2, hi - 4, hi - 8, ... before the
     * binary search, so the number of comparisons is logarithmic in the distance from the result to hi.
     */
    private static int gallopBackward(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue, final boolean lower) {
        // lt or leq
        final int compareLimit = lower ? -1 : 0;
        final int maxDistance = hi - lo;
        // every element at or after searchHi is after the result
        int searchHi = hi;
        int distance = 0;
        while (distance < maxDistance && doComparison(valuesToSort.get(hi - 1 - distance), searchValue) > compareLimit) {
            searchHi = hi - 1 - distance;
            distance = distance < (maxDistance >> 1) ? (distance << 1) + 1 : maxDistance;
        }
        return bound(valuesToSort, hi - distance, searchHi, searchValue, lower);
    }

    private static <ATTR extends Any> void insertionSort(
            WritableObjectChunk<Object, ATTR> valuesToSort, int offset, int length, int start) {
        final int end = offset + length;
        for (int ii = start; ii < end; ++ii) {
            final Object pivot = valuesToSort.get(ii);
            if (!gt(valuesToSort.get(ii - 1), pivot)) {
                continue;
            }
            if (ii - 1 == offset || !gt(valuesToSort.get(ii - 2), pivot)) {
                // the pivot belongs immediately before its predecessor
                valuesToSort.set(ii, valuesToSort.get(ii - 1));
                valuesToSort.set(ii - 1, pivot);
                continue;
            }
            // continue the gallop past the two elements already compared, as gallopBackward would
            final int maxDistance = ii - offset;
            final int insertAt = gallopBackwardFrom(valuesToSort, offset, ii, pivot, ii - 2, 1 < (maxDistance >> 1) ? 3 : maxDistance);
            final int shift = ii - insertAt;
            if (shift < TimsortUtils.INSERTION_COPY_SHIFT) {
                for (int jj = ii; jj > insertAt; --jj) {
                    valuesToSort.set(jj, valuesToSort.get(jj - 1));
                }
            } else {
                valuesToSort.copyFromChunk(valuesToSort, insertAt, insertAt + 1, shift);
            }
            valuesToSort.set(insertAt, pivot);
        }
    }

    private static int gallopBackwardFrom(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue, int searchHi, int distance) {
        final int maxDistance = hi - lo;
        while (distance < maxDistance && doComparison(valuesToSort.get(hi - 1 - distance), searchValue) > 0) {
            searchHi = hi - 1 - distance;
            distance = distance < (maxDistance >> 1) ? (distance << 1) + 1 : maxDistance;
        }
        return bound(valuesToSort, hi - distance, searchHi, searchValue, false);
    }

    private static void swap(WritableObjectChunk<Object, ?> valuesToSort, int a, int b) {
        final Object tempObject = valuesToSort.get(a);
        valuesToSort.set(a, valuesToSort.get(b));
        valuesToSort.set(b, tempObject);
    }

    public static class ObjectSortKernelContext<ATTR extends Any> implements Context {
        int minGallop;

        int runCount = 0;

        private final int[] runStarts;

        private final int[] runLengths;

        private final WritableObjectChunk<Object, ATTR> temporaryValues;

        private ObjectSortKernelContext(int size) {
            temporaryValues = WritableObjectChunk.makeWritableChunk((size + 2) / 2);
            runStarts = new int[(size + 31) / 32];
            runLengths = new int[(size + 31) / 32];
            minGallop = TimsortUtils.INITIAL_GALLOP;
        }

        public void sort(WritableChunk<ATTR> valuesToSort) {
            ObjectTimsortDescendingKernel.sort(this, valuesToSort.asWritableObjectChunk());
        }

        public void close() {
            temporaryValues.close();
        }
    }
}
