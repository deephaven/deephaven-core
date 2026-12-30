//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.clientsupport.gotorow;

import io.deephaven.api.util.ConcurrentMethod;
import io.deephaven.base.verify.Assert;
import io.deephaven.base.verify.Require;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.NotificationStepSource;
import io.deephaven.engine.table.impl.SortedColumnsAttribute;
import io.deephaven.engine.table.impl.SortingOrder;
import io.deephaven.engine.table.impl.lang.QueryLanguageFunctionUtils;
import io.deephaven.engine.table.impl.remote.ConstructSnapshot;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.util.compare.DoubleComparisons;
import io.deephaven.util.compare.FloatComparisons;
import io.deephaven.util.type.TypeUtils;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;

import java.math.BigDecimal;
import java.util.*;
import java.util.function.Predicate;

public class SeekRow {
    private final long startingRow;
    private final String columnName;
    private final Object seekValue;
    private final boolean insensitive;
    private final boolean contains;
    private final boolean isBackward;

    private ColumnSource columnSource;
    private boolean usePrev;

    private static final Logger log = LoggerFactory.getLogger(SeekRow.class);

    public SeekRow(long startingRow, String columnName, Object seekValue, boolean insensitive, boolean contains,
            boolean isBackward) {
        this.startingRow = startingRow < 0 ? 0 : startingRow;
        this.columnName = columnName;
        this.seekValue = seekValue;
        this.insensitive = insensitive;
        this.contains = contains;
        this.isBackward = isBackward;
    }

    @ConcurrentMethod
    public long seek(Table table) {
        final Mutable<Long> result = new MutableObject<>(null);

        ConstructSnapshot.callDataSnapshotFunction("SeekRow",
                ConstructSnapshot.makeSnapshotControl(false, table.isRefreshing(), (NotificationStepSource) table),
                ((nestedUsePrev, beforeClockValue) -> {
                    final Optional<SortingOrder> order = SortedColumnsAttribute.getOrderForColumn(table, columnName);
                    final RowSet rowSet = nestedUsePrev ? table.getRowSet().prev() : table.getRowSet();
                    columnSource = table.getColumnSource(columnName);
                    usePrev = nestedUsePrev;

                    if (order.isPresent() && canBinarySearch()) {
                        // past the end, the scan finds the first match forward and the last match backward,
                        // as it would from the last row forward or from the first row backward
                        final long start = startingRow < rowSet.size() ? startingRow
                                : isBackward ? 0 : Math.max(0, rowSet.size() - 1);
                        final Comparable currValue = (Comparable) columnSourceGet(rowSet.get(start));
                        int compareResult = nullSafeCompare(currValue, (Comparable) seekValue);

                        if (isBackward) {
                            // current row is seek value, check prev row
                            if (compareResult == 0 && start > 0) {
                                final Comparable prevValue = (Comparable) columnSourceGet(rowSet.get(start - 1));
                                if (nullSafeCompare(prevValue, (Comparable) seekValue) == 0) {
                                    result.setValue(start - 1);
                                    return true;
                                }
                                // prev row is not the seek value, loop to back and find the last value
                                // algorithm is the same as if seek value is below the current row
                            } else if ((compareResult > 0 && order.get() == SortingOrder.Ascending)
                                    || (compareResult < 0 && order.get() == SortingOrder.Descending)) {
                                // current row is greater than seek value and ascending
                                // current row is less than seek value and descending
                                // which means seek value is above the current row, find the last occurrence
                                result.setValue(findEdgeOccurrence(rowSet, 0, start, false,
                                        order.get() == SortingOrder.Ascending));
                                return true;
                            }
                            // seek value is below the current row
                            // loop to back and find the last value
                            result.setValue(findEdgeOccurrence(rowSet, start, rowSet.size() - 1, false,
                                    order.get() == SortingOrder.Ascending));
                            return true;

                        } else {
                            // current row is seek value, check next row
                            if (compareResult == 0 && start < rowSet.size() - 1) {
                                final Comparable nextValue = (Comparable) columnSourceGet(rowSet.get(start + 1));
                                if (nullSafeCompare(nextValue, (Comparable) seekValue) == 0) {
                                    result.setValue(start + 1);
                                    return true;
                                }
                                // next row is not the seek value, loop to start and find the first value
                                // algorithm is the same as if seek value is above the current row
                            } else if ((compareResult < 0 && order.get() == SortingOrder.Ascending)
                                    || (compareResult > 0 && order.get() == SortingOrder.Descending)) {
                                // current row is less than seek value and ascending
                                // current row is greater than seek value and descending
                                // which means seek value is below the current row, find the first occurrence
                                result.setValue(
                                        findEdgeOccurrence(rowSet, start, rowSet.size() - 1, true,
                                                order.get() == SortingOrder.Ascending));
                                return true;
                            }
                            // seek value is above the current row
                            // loop to start and find the first value
                            result.setValue(findEdgeOccurrence(rowSet, 0, start, true,
                                    order.get() == SortingOrder.Ascending));
                            return true;
                        }
                    }

                    long row;
                    if (isBackward) {
                        row = findRow(rowSet, 0, startingRow);
                        if (row >= 0) {
                            result.setValue(row);
                            return true;
                        }
                        row = findRow(rowSet, startingRow, rowSet.size());
                        if (row >= 0) {
                            result.setValue(row);
                            return true;
                        }
                    } else {
                        row = findRow(rowSet, startingRow + 1, rowSet.size());
                        if (row >= 0) {
                            result.setValue(row);
                            return true;
                        }
                        row = findRow(rowSet, 0, startingRow + 1);
                        if (row >= 0) {
                            result.setValue(row);
                            return true;
                        }
                    }
                    result.setValue(-1L);
                    return true;
                }));

        Assert.neqNull(result.getValue(), "result.getValue()");
        return result.getValue();
    }

    /**
     * Finds the first/last occurrence of the target value by using binary search
     *
     * @param start the starting index to search
     * @param end the ending index to search
     * @param findFirst whether to find the first or last occurrence (false for last)
     * @param isAscending whether the table is sorted in ascending order (false for descending)
     * @return the index of the first/last occurrence of the target value, -1 if not found
     */
    private long findEdgeOccurrence(RowSet index, long start, long end, boolean findFirst,
            boolean isAscending) {
        long result = -1;

        while (start <= end) {
            long mid = start + (end - start) / 2;
            Comparable midValue = (Comparable) columnSourceGet(index.get(mid));
            int compareResult = nullSafeCompare(midValue, (Comparable) seekValue);

            if (compareResult == 0) {
                result = mid;
                if (findFirst) {
                    end = mid - 1;
                } else {
                    start = mid + 1;
                }
            } else if ((compareResult < 0 && isAscending) || (compareResult > 0 && !isAscending)) {
                // mid less than target and list is ascending
                // mid more than target and list is descending
                // search right half
                start = mid + 1;
            } else {
                // other way around, search left half
                end = mid - 1;
            }
        }
        return result;
    }

    /**
     * A binary search over the sorted column can only find matches that compare equal to the seek value. A substring
     * match, or a case-insensitive match against a column sorted case-sensitively, need not. The seek value must also
     * be of the column's type to compare with its values, which a {@code char} column sought by a {@link String} is
     * not.
     */
    private boolean canBinarySearch() {
        if (seekValue instanceof String && (contains || insensitive)) {
            return false;
        }
        return seekValue == null || TypeUtils.getBoxedType(columnSource.getType()).isInstance(seekValue);
    }

    int nullSafeCompare(Comparable c1, Comparable c2) {
        if (c1 == c2) {
            return 0;
        }
        if (c1 == null) {
            return -1;
        }
        if (c2 == null) {
            return 1;
        }
        // sort() orders -0.0 and 0.0 as equal
        if (c1 instanceof Double && c2 instanceof Double) {
            return DoubleComparisons.compare((Double) c1, (Double) c2);
        }
        if (c1 instanceof Float && c2 instanceof Float) {
            return FloatComparisons.compare((Float) c1, (Float) c2);
        }
        // noinspection unchecked
        return c1.compareTo(c2);
    }

    /**
     * Makes the test of whether a column value matches the seek value, by the query language's equality, under which
     * -0.0 equals 0.0 and a {@link BigDecimal} 1.0 equals 1.00. Unlike that equality, NaN matches NaN, so that a seek
     * can find it. The typed tests apply only to a column of the seek value's type, whose non-null values they cast
     * without checking; values of any other column match by {@code equals}.
     */
    private static Predicate<Object> makeMatcher(final Object useSeek, final Class<?> columnType) {
        if (useSeek instanceof Double && columnType == double.class) {
            final double seekDouble = (Double) useSeek;
            if (Double.isNaN(seekDouble)) {
                return value -> value != null && Double.isNaN((Double) value);
            }
            return value -> value != null && QueryLanguageFunctionUtils.eq(seekDouble, (double) (Double) value);
        }
        if (useSeek instanceof Float && columnType == float.class) {
            final float seekFloat = (Float) useSeek;
            if (Float.isNaN(seekFloat)) {
                return value -> value != null && Float.isNaN((Float) value);
            }
            return value -> value != null && QueryLanguageFunctionUtils.eq(seekFloat, (float) (Float) value);
        }
        if (useSeek instanceof BigDecimal && BigDecimal.class.isAssignableFrom(columnType)) {
            final BigDecimal seekDecimal = (BigDecimal) useSeek;
            return value -> QueryLanguageFunctionUtils.eq(seekDecimal, (BigDecimal) value);
        }
        return value -> QueryLanguageFunctionUtils.eq(useSeek, value);
    }

    private Object columnSourceGet(long rowKey) {
        return usePrev ? columnSource.getPrev(rowKey) : columnSource.get(rowKey);
    }

    private long findRow(RowSet index, long start, long end) {
        final RowSet subIndex = index.subSetByPositionRange(start, end);

        final RowSet.Iterator it;
        if (isBackward) {
            it = subIndex.reverseIterator();
        } else {
            it = subIndex.iterator();
        }

        final Object useSeek =
                (seekValue instanceof String && insensitive) ? ((String) seekValue).toLowerCase() : seekValue;
        final Predicate<Object> matcher = makeMatcher(useSeek, columnSource.getType());

        for (; it.hasNext();) {
            long key = it.nextLong();
            Object value = columnSourceGet(key);
            if (useSeek instanceof String) {
                value = value == null ? null : value.toString();
                if (insensitive) {
                    value = value == null ? null : ((String) value).toLowerCase();
                }
            }
            // noinspection ConstantConditions
            if (contains && useSeek instanceof String && value != null
                    && ((String) value).contains((String) useSeek)) {
                return Require.geqZero(index.find(key), "index.find(key)");
            }
            if (matcher.test(value)) {
                return Require.geqZero(index.find(key), "index.find(key)");
            }
        }

        return -1L;
    }
}
