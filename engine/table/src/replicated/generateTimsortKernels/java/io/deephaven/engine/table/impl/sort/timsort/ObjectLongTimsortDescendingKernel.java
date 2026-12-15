//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
// ****** AUTO-GENERATED CLASS - DO NOT EDIT MANUALLY
// ****** Run GenerateTimsortKernels or ./gradlew generateTimsortKernels to regenerate
//
// @formatter:off
package io.deephaven.engine.table.impl.sort.timsort;

import io.deephaven.chunk.IntChunk;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.ObjectChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.ChunkLengths;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.engine.table.impl.sort.LongSortKernel;
import io.deephaven.util.annotations.VisibleForTesting;
import io.deephaven.util.compare.ObjectComparisons;
import java.lang.Object;
import java.lang.Override;

/**
 * This implements a timsort kernel for Objects.
 * <p>
 * <a href="https://bugs.python.org/file4451/timsort.txt">bugs.python.org</a> and
 * <a href="https://en.wikipedia.org/wiki/Timsort">Wikipedia</a> do a decent job of describing the algorithm.
 */
public final class ObjectLongTimsortDescendingKernel {
    private ObjectLongTimsortDescendingKernel() {
    }

    public <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> createContextInstance(
            int size) {
        return new ObjectLongSortKernelContext<>(size);
    }

    public static <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> createContext(
            final int size) {
        return new ObjectLongTimsortDescendingKernel().createContextInstance(size);
    }

    /**
     * Sort the values in valuesToSort permuting the valuesToPermute chunk in the same way.
     * <p>
     * The offsetsIn chunk is contains the offset of runs to sort in valuesToPermute; and the lengthsIn contains the
     * length of the runs. This allows the kernel to be used for a secondary column sort, chaining it together with
     * fewer runs sorted on each pass.
     */
    static <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void sort(
            ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> context,
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort,
            IntChunk<? extends ChunkPositions> offsetsIn,
            IntChunk<? extends ChunkLengths> lengthsIn) {
        final int numberRuns = offsetsIn.size();
        for (int run = 0; run < numberRuns; ++run) {
            final int offset = offsetsIn.get(run);
            final int length = lengthsIn.get(run);
            context.kernel().timSort(context, valuesToPermute, valuesToSort, offset, length);
        }
    }

    /**
     * Sort the values in valuesToSort permuting the valuesToPermute chunk in the same way.
     * <p>
     * The offsetsIn chunk is contains the offset of runs to sort in valuesToPermute; and the lengthsIn contains the
     * length of the runs. This allows the kernel to be used for a secondary column sort, chaining it together with
     * fewer runs sorted on each pass.
     */
    public static <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void sort(
            ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> context,
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort) {
        context.kernel().timSort(context, valuesToPermute, valuesToSort, 0, valuesToPermute.size());
    }

    private <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void timSort(
            ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> context,
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort, int offset, int length) {
        if (length <= 1) {
            return;
        }
        final int minRun = TimsortUtils.getRunLength(length);
        if (length <= minRun) {
            insertionSort(valuesToPermute, valuesToSort, offset, length, offset + 1);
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
                        swap(valuesToPermute, valuesToSort, ii + startRun, endRun - ii - 1);
                    }
                }
                insertionSort(valuesToPermute, valuesToSort, startRun, actualLength, endRun);
                context.runLengths[context.runCount] = actualLength;
                startRun += actualLength;
            } else {
                if (descending) {
                    // reverse the current run
                    for (int ii = 0; ii < foundLength / 2; ++ii) {
                        swap(valuesToPermute, valuesToSort, ii + startRun, endRun - ii - 1);
                    }
                }
                // now an ascending run
                context.runLengths[context.runCount] = foundLength;
                startRun = endRun;
            }
            context.runCount++;
            // check the invariants at the top of the stack
            ensureMergeInvariants(context, valuesToPermute, valuesToSort);
        }
        while (context.runCount > 1) {
            final int length2 = context.runLengths[context.runCount - 1];
            final int start1 = context.runStarts[context.runCount - 2];
            final int length1 = context.runLengths[context.runCount - 2];
            merge(context, valuesToPermute, valuesToSort, start1, length1, length2);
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
    private <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void ensureMergeInvariants(
            ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> context,
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort) {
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
                merge(context, valuesToPermute, valuesToSort, yStart, yLen, xLen);
                // unchanged: context.runStarts[yStart];
                context.runLengths[yIndex] += xLen;
            } else {
                // merge y and z
                final int zStart = context.runStarts[zIndex];
                merge(context, valuesToPermute, valuesToSort, zStart, zLen, yLen);
                // unchanged: context.runStarts[zIndex];
                context.runLengths[zIndex] += yLen;
                context.runStarts[yIndex] = xStart;
                context.runLengths[yIndex] = xLen;
            }
            context.runCount--;
        }
    }

    private <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void merge(
            ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> context,
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort, int start1, int length1,
            int length2) {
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
            copyToTemporary(context, valuesToPermute, valuesToSort, mergeStartPosition, remaining1);
            // now we need to do the merge from temporary and remaining2 into remaining1 (so start at the front,
            // because we've preserved all the values of run1
            frontMerge(context, valuesToPermute, valuesToSort, mergeStartPosition, start2, remaining2);
        } else {
            copyToTemporary(context, valuesToPermute, valuesToSort, start2, remaining2);
            // now we need to do the merge from temporary and remaining1 into the remaining two area (so start at the
            // back, because we've preserved all the values of run2)
            backMerge(context, valuesToPermute, valuesToSort, mergeStartPosition, remaining1);
        }
    }

    /**
     * Merge context temporary and run2 between mergeStartPosition and length2 (which is not the full run length, but
     * the length of things we might need to merge.
     */
    private <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void frontMerge(
            ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> context,
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort,
            final int mergeStartPosition, final int start2, final int length2) {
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
                    valuesToSort.set(ii, val1);
                    valuesToPermute.set(ii++, context.temporaryKeys.get(tempCursor));
                    if (++tempCursor == run1size) {
                        break nodataleft;
                    }
                    val1 = context.temporaryValues.get(tempCursor);
                    run1wins++;
                    run2wins = 0;
                } else {
                    valuesToSort.set(ii, val2);
                    valuesToPermute.set(ii++, valuesToPermute.get(run2Cursor));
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
                    copyToChunk(context.temporaryKeys, context.temporaryValues, valuesToPermute, valuesToSort, tempCursor, ii, gallopLength1);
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
                    copyToChunk(valuesToPermute, valuesToSort, valuesToPermute, valuesToSort, run2Cursor, ii, gallopLength2);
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
            valuesToPermute.set(ii, context.temporaryKeys.get(tempCursor));
            tempCursor++;
            ii++;
        }
    }

    /**
     * Merge context temporary and run1 between mergeStartPosition + length1 + temporary.length
     */
    private <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void backMerge(
            ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> context,
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort,
            final int mergeStartPosition, final int length1) {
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
                    valuesToSort.set(ii, val2);
                    valuesToPermute.set(ii--, context.temporaryKeys.get(tempCursor));
                    if (--tempCursor < 0) {
                        break nodataleft;
                    }
                    val2 = context.temporaryValues.get(tempCursor);
                    run2wins++;
                    run1wins = 0;
                } else {
                    valuesToSort.set(ii, val1);
                    valuesToPermute.set(ii--, valuesToPermute.get(run1Cursor));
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
                    copyToChunk(context.temporaryKeys, context.temporaryValues, valuesToPermute, valuesToSort, copyUntil2, ii - gallopLength2 + 1, gallopLength2);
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
                    copyToChunk(valuesToPermute, valuesToSort, valuesToPermute, valuesToSort, copyUntil1, ii - gallopLength1 + 1, gallopLength1);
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
            valuesToPermute.set(ii, context.temporaryKeys.get(tempCursor));
            tempCursor--;
            ii--;
        }
    }

    private static <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void copyToTemporary(
            ObjectLongSortKernelContext<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> context,
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort, int mergeStartPosition,
            int remaining1) {
        context.temporaryValues.setSize(remaining1);
        context.temporaryKeys.setSize(remaining1);
        context.temporaryValues.copyFromChunk(valuesToSort, mergeStartPosition, 0, remaining1);
        context.temporaryKeys.copyFromChunk(valuesToPermute, mergeStartPosition, 0, remaining1);
    }

    private static <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void copyToChunk(
            LongChunk<PERMUTE_VALUES_ATTR> rowSetSource,
            ObjectChunk<Object, SORT_VALUES_ATTR> valuesSource,
            WritableLongChunk<PERMUTE_VALUES_ATTR> permuteValuesDest,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> sortValuesDest, int sourceStart,
            int destStart, int length) {
        sortValuesDest.copyFromChunk(valuesSource, sourceStart, destStart, length);
        permuteValuesDest.copyFromChunk(rowSetSource, sourceStart, destStart, length);
    }

    private int upperBound(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue) {
        // when we binary search in 1, we must identify a position for search value that is *after* our test values;
        // because the values from run 2 may never be inserted before an equal value from run 1
        // 
        // lo is inclusive, hi is exclusive
        // 
        // returns the position of the first element that is > searchValue or hi if there is no such element
        return bound(valuesToSort, lo, hi, searchValue, false);
    }

    private int lowerBound(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue) {
        // when we binary search in 2, we must identify a position for search value that is *before* our test values;
        // because the values from run 1 may never be inserted after an equal value from run 2
        return bound(valuesToSort, lo, hi, searchValue, true);
    }

    private int bound(ObjectChunk<Object, ?> valuesToSort, int lo, int hi, Object searchValue,
            final boolean lower) {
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
    private int gallopForward(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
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
    private int gallopBackward(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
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

    private <SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> void insertionSort(
            WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
            WritableObjectChunk<Object, SORT_VALUES_ATTR> valuesToSort, int offset, int length,
            int start) {
        final int end = offset + length;
        for (int ii = start; ii < end; ++ii) {
            final Object pivot = valuesToSort.get(ii);
            if (!gt(valuesToSort.get(ii - 1), pivot)) {
                continue;
            }
            final long pivotPermute = valuesToPermute.get(ii);
            if (ii - 1 == offset || !gt(valuesToSort.get(ii - 2), pivot)) {
                // the pivot belongs immediately before its predecessor
                valuesToSort.set(ii, valuesToSort.get(ii - 1));
                valuesToPermute.set(ii, valuesToPermute.get(ii - 1));
                valuesToSort.set(ii - 1, pivot);
                valuesToPermute.set(ii - 1, pivotPermute);
                continue;
            }
            // continue the gallop past the two elements already compared, as gallopBackward would
            final int maxDistance = ii - offset;
            final int insertAt = gallopBackwardFrom(valuesToSort, offset, ii, pivot, ii - 2, 1 < (maxDistance >> 1) ? 3 : maxDistance);
            final int shift = ii - insertAt;
            if (shift < TimsortUtils.INSERTION_COPY_SHIFT) {
                for (int jj = ii; jj > insertAt; --jj) {
                    valuesToSort.set(jj, valuesToSort.get(jj - 1));
                    valuesToPermute.set(jj, valuesToPermute.get(jj - 1));
                }
            } else {
                valuesToSort.copyFromChunk(valuesToSort, insertAt, insertAt + 1, shift);
                valuesToPermute.copyFromChunk(valuesToPermute, insertAt, insertAt + 1, shift);
            }
            valuesToSort.set(insertAt, pivot);
            valuesToPermute.set(insertAt, pivotPermute);
        }
    }

    private int gallopBackwardFrom(ObjectChunk<Object, ?> valuesToSort, int lo, int hi,
            Object searchValue, int searchHi, int distance) {
        final int maxDistance = hi - lo;
        while (distance < maxDistance && doComparison(valuesToSort.get(hi - 1 - distance), searchValue) > 0) {
            searchHi = hi - 1 - distance;
            distance = distance < (maxDistance >> 1) ? (distance << 1) + 1 : maxDistance;
        }
        return bound(valuesToSort, hi - distance, searchHi, searchValue, false);
    }

    private static void swap(WritableLongChunk<?> valuesToPermute,
            WritableObjectChunk<Object, ?> valuesToSort, int a, int b) {
        final long tempPermuteValue = valuesToPermute.get(a);
        final Object tempObject = valuesToSort.get(a);
        valuesToPermute.set(a, valuesToPermute.get(b));
        valuesToSort.set(a, valuesToSort.get(b));
        valuesToPermute.set(b, tempPermuteValue);
        valuesToSort.set(b, tempObject);
    }

    public class ObjectLongSortKernelContext<SORT_VALUES_ATTR extends Any, PERMUTE_VALUES_ATTR extends Any> implements LongSortKernel<SORT_VALUES_ATTR, PERMUTE_VALUES_ATTR> {
        int minGallop;

        int runCount = 0;

        private final int[] runStarts;

        private final int[] runLengths;

        private final WritableLongChunk<PERMUTE_VALUES_ATTR> temporaryKeys;

        private final WritableObjectChunk<Object, SORT_VALUES_ATTR> temporaryValues;

        private ObjectLongSortKernelContext(int size) {
            temporaryKeys = WritableLongChunk.makeWritableChunk((size + 2) / 2);
            temporaryValues = WritableObjectChunk.makeWritableChunk((size + 2) / 2);
            runStarts = new int[(size + 31) / 32];
            runLengths = new int[(size + 31) / 32];
            minGallop = TimsortUtils.INITIAL_GALLOP;
        }

        @Override
        public void sort(WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
                WritableChunk<SORT_VALUES_ATTR> valuesToSort) {
            ObjectLongTimsortDescendingKernel.this.sort(this, valuesToPermute, valuesToSort.asWritableObjectChunk());
        }

        @Override
        public void sort(WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
                WritableChunk<SORT_VALUES_ATTR> valuesToSort,
                IntChunk<? extends ChunkPositions> offsetsIn,
                IntChunk<? extends ChunkLengths> lengthsIn) {
            ObjectLongTimsortDescendingKernel.this.sort(this, valuesToPermute, valuesToSort.asWritableObjectChunk(), offsetsIn, lengthsIn);
        }

        @Override
        public void sort(WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
                WritableChunk<SORT_VALUES_ATTR> valuesToSort, int offset, int length) {
            ObjectLongTimsortDescendingKernel.this.timSort(this, valuesToPermute, valuesToSort.asWritableObjectChunk(), offset, length);
        }

        @Override
        public void merge(WritableLongChunk<PERMUTE_VALUES_ATTR> valuesToPermute,
                WritableChunk<SORT_VALUES_ATTR> valuesToSort, int start1, int length1,
                int length2) {
            // each merge starts galloping from the initial threshold, independent of earlier sorts with this context
            minGallop = TimsortUtils.INITIAL_GALLOP;
            ObjectLongTimsortDescendingKernel.this.merge(this, valuesToPermute, valuesToSort.asWritableObjectChunk(), start1, length1, length2);
        }

        @Override
        public void close() {
            temporaryKeys.close();
            temporaryValues.close();
        }

        private ObjectLongTimsortDescendingKernel kernel() {
            return ObjectLongTimsortDescendingKernel.this;
        }
    }
}
