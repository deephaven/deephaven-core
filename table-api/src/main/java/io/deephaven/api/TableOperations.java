//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.api;

import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.agg.spec.AggSpec;
import io.deephaven.api.filter.Filter;
import io.deephaven.api.snapshot.SnapshotWhenOptions;
import io.deephaven.api.snapshot.SnapshotWhenOptions.Flag;
import io.deephaven.api.updateby.UpdateByControl;
import io.deephaven.api.updateby.UpdateByOperation;
import io.deephaven.api.util.ConcurrentMethod;

import java.util.Collection;

/**
 * Table operations is a user-accessible api for modifying tables or building up table operations.
 *
 * @param <TOPS> the table operations type
 * @param <TABLE> the table type
 */
public interface TableOperations<TOPS extends TableOperations<TOPS, TABLE>, TABLE> {
    boolean AGG_BY_PRESERVE_EMPTY_DEFAULT = false;

    // -------------------------------------------------------------------------------------------

    /**
     * Returns a table containing the first {@code size} rows of this table, or all rows if it has fewer. On a blink
     * table, the result keeps the first {@code size} rows, counting the rows in this table when the operation starts
     * and then the rows added later, so it can contain rows that are no longer in this table.
     *
     * @param size the number of rows; must be non-negative
     * @return a new table containing the first {@code size} rows
     */
    @ConcurrentMethod
    TOPS head(long size);

    /**
     * Returns a table containing the last {@code size} rows of this table, or all rows if it has fewer. On a blink
     * table, the result keeps the last {@code size} rows added across update cycles, so it can contain rows that are no
     * longer in this table.
     *
     * @param size the number of rows; must be non-negative
     * @return a new table containing the last {@code size} rows
     */
    @ConcurrentMethod
    TOPS tail(long size);

    // -------------------------------------------------------------------------------------------

    /**
     * Creates a new table with the same rows in reverse order: the first row becomes the last, and the last row becomes
     * the first.
     *
     * @return the reversed table
     */
    @ConcurrentMethod
    TOPS reverse();

    // -------------------------------------------------------------------------------------------

    /**
     * Creates a table with a single static snapshot of {@code this}.
     *
     * @return the snapshot
     */
    TOPS snapshot();

    /**
     * Creates a table that captures a snapshot of {@code this} whenever {@code trigger} updates.
     *
     * <p>
     * Equivalent to {@code snapshotWhen(trigger, SnapshotWhenOptions.of(features))}.
     *
     * @param trigger the trigger table
     * @param features the snapshot features
     * @return the snapshotting table
     * @see #snapshotWhen(Object, SnapshotWhenOptions)
     * @see SnapshotWhenOptions#of(Flag...)
     */
    TOPS snapshotWhen(TABLE trigger, Flag... features);

    /**
     * Creates a table that captures a snapshot of {@code this} whenever {@code trigger} updates.
     *
     * <p>
     * Equivalent to {@code snapshotWhen(trigger, SnapshotWhenOptions.of(features, stampColumns))}.
     *
     * <p>
     * See {@link SnapshotWhenOptions} for details on the {@code stampColumns}.
     *
     * @param trigger the trigger table
     * @param features the snapshot features
     * @param stampColumns the stamp columns
     * @return the snapshotting table
     * @see #snapshotWhen(Object, SnapshotWhenOptions)
     * @see SnapshotWhenOptions#of(Iterable, String...)
     */
    TOPS snapshotWhen(TABLE trigger, Collection<Flag> features, String... stampColumns);

    /**
     * Creates a table that captures a snapshot of {@code this} whenever {@code trigger} updates.
     *
     * @param trigger the trigger table
     * @param options the snapshot options
     * @return the snapshotting table
     * @see SnapshotWhenOptions
     */
    TOPS snapshotWhen(TABLE trigger, SnapshotWhenOptions options);

    // -------------------------------------------------------------------------------------------

    /**
     * Sorts the rows of {@code this} table in ascending order by the given columns.
     *
     * @param columnsToSortBy the columns to sort by. The first column sets the primary order, and each later column
     *        orders only the rows whose values are equal in all earlier columns.
     * @return the sorted table
     */
    @ConcurrentMethod
    TOPS sort(String... columnsToSortBy);

    /**
     * Sorts the rows of {@code this} table in descending order by the given columns.
     *
     * @param columnsToSortBy the columns to sort by. The first column sets the primary order, and each later column
     *        orders only the rows whose values are equal in all earlier columns.
     * @return the sorted table
     */
    @ConcurrentMethod
    TOPS sortDescending(String... columnsToSortBy);

    /**
     * Sorts the rows of {@code this} table by the given sort columns, each in its own direction.
     *
     * @param columnsToSortBy the columns to sort by, each with its direction. The first column sets the primary order,
     *        and each later column orders only the rows whose values are equal in all earlier columns.
     * @return the sorted table
     */
    @ConcurrentMethod
    TOPS sort(Collection<SortColumn> columnsToSortBy);

    // -------------------------------------------------------------------------------------------

    @ConcurrentMethod
    TOPS where(String... filters);

    @ConcurrentMethod
    TOPS where(Filter filter);

    // -------------------------------------------------------------------------------------------

    /**
     * Filters {@code this} table based on the set of values in the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #whereIn(Object, Collection)}.
     *
     * @param rightTable the filtering table.
     * @param columnsToMatch the columns to match between the two tables
     * @return a new table filtered on right table
     */
    TOPS whereIn(TABLE rightTable, String... columnsToMatch);

    /**
     * Filters {@code this} table based on the set of values in the {@code rightTable}.
     *
     * <p>
     * Note that when the set of values in the {@code rightTable} changes, rows of {@code this} table are re-evaluated:
     * adding values re-evaluates the rows not currently in the result, and removing values re-evaluates the rows
     * currently in the result. A {@code rightTable} update that leaves its set of values unchanged re-evaluates no
     * rows. The intention is that the set of values in the {@code rightTable} changes infrequently compared with
     * {@code this} table.
     *
     * @param rightTable the filtering table.
     * @param columnsToMatch the columns to match between the two tables
     * @return a new table filtered on right table
     */
    TOPS whereIn(TABLE rightTable, Collection<? extends JoinMatch> columnsToMatch);

    // -------------------------------------------------------------------------------------------

    /**
     * Filters {@code this} table based on the set of values <b>not</b> in the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #whereNotIn(Object, Collection)}.
     *
     * @param rightTable the filtering table.
     * @param columnsToMatch the columns to match between the two tables
     * @return a new table filtered on right table
     */
    TOPS whereNotIn(TABLE rightTable, String... columnsToMatch);

    /**
     * Filters {@code this} table based on the set of values <b>not</b> in the {@code rightTable}.
     *
     * <p>
     * Note that when the set of values in the {@code rightTable} changes, rows of {@code this} table are re-evaluated:
     * adding values re-evaluates the rows currently in the result, and removing values re-evaluates the rows not
     * currently in the result. A {@code rightTable} update that leaves its set of values unchanged re-evaluates no
     * rows. The intention is that the set of values in the {@code rightTable} changes infrequently compared with
     * {@code this} table.
     *
     * @param rightTable the filtering table.
     * @param columnsToMatch the columns to match between the two tables
     * @return a new table filtered on right table
     */
    TOPS whereNotIn(TABLE rightTable, Collection<? extends JoinMatch> columnsToMatch);

    /**
     * Extracts a subset of a table by row position.
     * <p>
     * If both firstPosition and lastPosition are positive, then the rows are counted from the beginning of the table.
     * The firstPosition is inclusive, and the lastPosition is exclusive. The {@link #head}(N) call is equivalent to
     * slice(0, N). The firstPosition must be less than or equal to the lastPosition.
     * <p>
     * If firstPosition is positive and lastPosition is negative, then the firstRow is counted from the beginning of the
     * table, inclusively. The lastPosition is counted from the end of the table. For example, slice(1, -1) includes all
     * rows but the first and last. If the lastPosition would be before the firstRow, the result is an emptyTable.
     * <p>
     * If firstPosition is negative, and lastPosition is zero, then the firstRow is counted from the end of the table,
     * and the end of the slice is the size of the table. slice(-N, 0) is equivalent to {@link #tail}(N).
     * <p>
     * If the firstPosition is negative and the lastPosition is negative, they are both counted from the end of the
     * table. For example, slice(-2, -1) returns the second to last row of the table.
     * <p>
     * If firstPosition is negative and lastPosition is positive, then firstPosition is counted from the end of the
     * table, inclusively. The lastPosition is counted from the beginning of the table, exclusively. For example,
     * slice(-3, 5) returns all rows starting from the third-last row to the fifth row of the table. If there are no
     * rows between these positions, the function will return an empty table.
     *
     * @param firstPositionInclusive the first position to include in the result
     * @param lastPositionExclusive the position at which the slice ends (exclusive)
     * @return a new Table, which is the request subset of rows from the original table
     */
    @ConcurrentMethod
    TOPS slice(long firstPositionInclusive, long lastPositionExclusive);

    // -------------------------------------------------------------------------------------------

    @ConcurrentMethod
    TOPS view(String... columns);

    @ConcurrentMethod
    TOPS view(Collection<? extends Selectable> columns);

    // -------------------------------------------------------------------------------------------

    @ConcurrentMethod
    TOPS updateView(String... columns);

    @ConcurrentMethod
    TOPS updateView(Collection<? extends Selectable> columns);

    // -------------------------------------------------------------------------------------------

    TOPS update(String... columns);

    TOPS update(Collection<? extends Selectable> columns);

    // -------------------------------------------------------------------------------------------

    /**
     * Compute column formulas on demand.
     *
     * <p>
     * Delegates to {@link #lazyUpdate(Collection)}.
     *
     * @param columns the columns to add
     * @return a new Table with the columns added; to be computed on demand
     */
    TOPS lazyUpdate(String... columns);

    /**
     * Compute column formulas on demand.
     *
     * <p>
     * Lazy update defers computation until required for a set of values, and caches the results for a set of input
     * values. This uses less RAM than an update statement when you have a smaller set of unique values. Less
     * computation than an updateView is needed, because the results are saved in a cache.
     * </p>
     *
     * <p>
     * If you have many unique values, you should instead use an update statement, which will have more memory efficient
     * structures. Values are never removed from the lazyUpdate cache, so it should be used judiciously on a ticking
     * table.
     * </p>
     *
     * @param columns the columns to add
     * @return a new Table with the columns added; to be computed on demand
     */
    TOPS lazyUpdate(Collection<? extends Selectable> columns);

    // -------------------------------------------------------------------------------------------

    TOPS select();

    TOPS select(String... columns);

    TOPS select(Collection<? extends Selectable> columns);

    // -------------------------------------------------------------------------------------------

    /**
     * Perform a natural-join with the {@code rightTable} with {@link NaturalJoinType} defaulting to
     * {@link NaturalJoinType#ERROR_ON_DUPLICATE ERROR_ON_DUPLICATE}.
     *
     * <p>
     * Delegates to {@link #naturalJoin(Object, Collection, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @return the natural-joined table
     */
    TOPS naturalJoin(TABLE rightTable, String columnsToMatch);

    /**
     * Perform a natural-join with the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #naturalJoin(Object, Collection, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @param joinType The {@link NaturalJoinType type} of join to perform
     * @return the natural-joined table
     */
    TOPS naturalJoin(TABLE rightTable, String columnsToMatch, NaturalJoinType joinType);

    /**
     * Perform a natural-join with the {@code rightTable} with {@link NaturalJoinType} defaulting to
     * {@link NaturalJoinType#ERROR_ON_DUPLICATE ERROR_ON_DUPLICATE}.
     *
     * <p>
     * Delegates to {@link #naturalJoin(Object, Collection, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @param columnsToAdd A comma separated list with the columns from the right side that need to be added to the left
     *        side as a result of the match.
     * @return the natural-joined table
     */
    TOPS naturalJoin(TABLE rightTable, String columnsToMatch, String columnsToAdd);

    /**
     * Perform a natural-join with the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #naturalJoin(Object, Collection, Collection, NaturalJoinType)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @param columnsToAdd A comma separated list with the columns from the right side that need to be added to the left
     *        side as a result of the match.
     * @param joinType The {@link NaturalJoinType type} of join to perform
     * @return the natural-joined table
     */
    TOPS naturalJoin(TABLE rightTable, String columnsToMatch, String columnsToAdd, NaturalJoinType joinType);

    /**
     * Perform a natural-join with the {@code rightTable} with {@link NaturalJoinType} defaulting to
     * {@link NaturalJoinType#ERROR_ON_DUPLICATE ERROR_ON_DUPLICATE}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch The match pair conditions.
     * @param columnsToAdd The columns from the right side that need to be added to the left side as a result of the
     *        match.
     * @return the natural-joined table
     */
    TOPS naturalJoin(TABLE rightTable, Collection<? extends JoinMatch> columnsToMatch,
            Collection<? extends JoinAddition> columnsToAdd);

    /**
     * Perform a natural-join with the {@code rightTable}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch The match pair conditions.
     * @param columnsToAdd The columns from the right side that need to be added to the left side as a result of the
     *        match.
     * @param joinType The {@link NaturalJoinType type} of join to perform
     * @return the natural-joined table
     */
    TOPS naturalJoin(TABLE rightTable, Collection<? extends JoinMatch> columnsToMatch,
            Collection<? extends JoinAddition> columnsToAdd, NaturalJoinType joinType);

    // -------------------------------------------------------------------------------------------

    /**
     * Perform an exact-join with the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #exactJoin(Object, Collection, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @return the exact-joined table
     */
    TOPS exactJoin(TABLE rightTable, String columnsToMatch);

    /**
     * Perform an exact-join with the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #exactJoin(Object, Collection, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @param columnsToAdd A comma separated list with the columns from the right side that need to be added to the left
     *        side as a result of the match.
     * @return the exact-joined table
     */
    TOPS exactJoin(TABLE rightTable, String columnsToMatch, String columnsToAdd);

    /**
     * Perform an exact-join with the {@code rightTable}.
     *
     * <p>
     * Similar to {@link #naturalJoin(Object, Collection, Collection)}, but requires that exactly one match from the
     * {@code rightTable}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch The match pair conditions.
     * @param columnsToAdd The columns from the right side that need to be added to the left side as a result of the
     *        match.
     * @return the exact-joined table
     */
    TOPS exactJoin(TABLE rightTable, Collection<? extends JoinMatch> columnsToMatch,
            Collection<? extends JoinAddition> columnsToAdd);

    // -------------------------------------------------------------------------------------------

    /**
     * Perform a cross join with the {@code rightTable}.
     *
     * <p>
     * Equivalent to {@code join(rightTable, emptyList(), emptyList())}.
     *
     * @param rightTable The right side table on the join.
     * @return a new table joined according to the specification with zero key-columns and includes all right columns
     * @see #join(Object, Collection, Collection)
     */
    TOPS join(TABLE rightTable);

    /**
     * Perform a cross join with the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #join(Object, Collection, Collection, int)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @return a new table joined according to the specification in columnsToMatch and includes all columns from the
     *         right table except those whose names match a left column in columnsToMatch
     * @see #join(Object, Collection, Collection, int)
     */
    TOPS join(TABLE rightTable, String columnsToMatch);

    /**
     * Perform a cross join with the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #join(Object, Collection, Collection, int)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @param columnsToAdd A comma separated list with the columns from the right side that need to be added to the left
     *        side as a result of the match.
     * @return a new table joined according to the specification in columnsToMatch and columnsToAdd
     * @see #join(Object, Collection, Collection, int)
     */
    TOPS join(TABLE rightTable, String columnsToMatch, String columnsToAdd);


    /**
     * Perform a cross join with the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #join(Object, Collection, Collection, int)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ("leftColumn=rightColumn" or
     *        "columnFoundInBoth")
     * @param columnsToAdd A comma separated list with the columns from the right side that need to be added to the left
     *        side as a result of the match.
     * @param reserveBits The number of bits to reserve for rightTable groups, between 1 and 62 (inclusive).
     * @return a new table joined according to the specification in columnsToMatch and columnsToAdd
     * @see #join(Object, Collection, Collection, int)
     */
    TOPS join(TABLE rightTable, String columnsToMatch, String columnsToAdd, int reserveBits);


    /**
     * Perform a cross join with the {@code rightTable}.
     *
     * <p>
     * Delegates to {@link #join(Object, Collection, Collection, int)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch The match pair conditions.
     * @param columnsToAdd The columns from the right side that need to be added to the left side as a result of the
     *        match.
     * @return a new table joined according to the specification in columnsToMatch and columnsToAdd
     */
    TOPS join(TABLE rightTable, Collection<? extends JoinMatch> columnsToMatch,
            Collection<? extends JoinAddition> columnsToAdd);

    /**
     * Perform a cross join with the {@code rightTable}.
     *
     * <p>
     * Returns a table that is the cartesian product of left rows X right rows, with one column for each of {@code this}
     * table's columns, and one column corresponding to each of the {@code rightTable}'s columns that are included in
     * the {@code columnsToAdd} argument. The rows are ordered first by the {@code this} table then by the
     * {@code rightTable}. If {@code columnsToMatch} is non-empty then the product is filtered by the supplied match
     * conditions.
     *
     * <p>
     * To efficiently produce updates, the bits that represent a key for a given row are split into two. Unless
     * specified, join reserves 10 bits to represent a right row. When there are too few bits to represent all of the
     * right rows for a given aggregation group the table will shift a bit from the left side to the right side. The
     * default of 10 bits was carefully chosen because it results in an efficient implementation to process live
     * updates. A join whose result can never change, such as a join of two static tables, ignores {@code reserveBits}
     * and uses just enough bits for its right rows.
     *
     * <p>
     * An io.deephaven.engine.exceptions.OutOfKeySpaceException is thrown when the total number of bits needed to
     * express the result table exceeds that needed to represent Long.MAX_VALUE. There are a few work arounds:
     *
     * <p>
     * - If the left table is sparse, consider flattening the left table.
     * <p>
     * - If there are no key-columns and the right table is sparse, consider flattening the right table.
     * <p>
     * - If the maximum size of a right table's group is small, you can reserve fewer bits by setting
     * {@code reserveBits} on initialization.
     *
     * <p>
     * Note: If you know that a given group has at most one right-row then you should prefer using
     * {@link #naturalJoin(Object, Collection, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch The match pair conditions.
     * @param columnsToAdd The columns from the right side that need to be added to the left side as a result of the
     *        match.
     * @param reserveBits The number of bits to reserve for rightTable groups, between 1 and 62 (inclusive).
     * @return a new table joined according to the specification in columnsToMatch and columnsToAdd
     */
    TOPS join(TABLE rightTable, Collection<? extends JoinMatch> columnsToMatch,
            Collection<? extends JoinAddition> columnsToAdd, int reserveBits);

    // -------------------------------------------------------------------------------------------

    /**
     * Perform an as-of join with the {@code rightTable}.
     *
     * <p>
     * When more than one right row has the same exact match keys and the same closest value in the as-of column, the
     * last of those rows in {@code rightTable} is matched.
     *
     * <p>
     * Delegates to {@link #asOfJoin(Object, Collection, AsOfJoinMatch, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ({@code "leftColumn>=rightColumn"},
     *        {@code "leftColumn>rightColumn"}, {@code "columnFoundInBoth"}).
     * @return a new table joined according to the specification in columnsToMatch
     */
    TOPS aj(TABLE rightTable, String columnsToMatch);

    /**
     * Perform an as-of join with the {@code rightTable}.
     *
     * <p>
     * When more than one right row has the same exact match keys and the same closest value in the as-of column, the
     * last of those rows in {@code rightTable} is matched.
     *
     * <p>
     * Delegates to {@link #asOfJoin(Object, Collection, AsOfJoinMatch, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ({@code "leftColumn>=rightColumn"},
     *        {@code "leftColumn>rightColumn"}, {@code "columnFoundInBoth"}).
     * @param columnsToAdd A comma separated list with the columns from the right side that need to be added to the left
     *        side as a result of the match.
     * @return a new table joined according to the specification in columnsToMatch and columnsToAdd
     */
    TOPS aj(TABLE rightTable, String columnsToMatch, String columnsToAdd);

    // -------------------------------------------------------------------------------------------

    /**
     * Perform an reverse-as-of join with the {@code rightTable}.
     *
     * <p>
     * When more than one right row has the same exact match keys and the same closest value in the as-of column, the
     * first of those rows in {@code rightTable} is matched.
     *
     * <p>
     * Delegates to {@link #asOfJoin(Object, Collection, AsOfJoinMatch, Collection)}.
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ({@code "leftColumn<=rightColumn"},
     *        {@code "leftColumn<rightColumn"}, {@code "columnFoundInBoth"}).
     * @return a new table joined according to the specification in columnsToMatch
     */
    TOPS raj(TABLE rightTable, String columnsToMatch);

    /**
     * Perform a reverse-as-of join with the {@code rightTable}.
     *
     * <p>
     * When more than one right row has the same exact match keys and the same closest value in the as-of column, the
     * first of those rows in {@code rightTable} is matched.
     *
     * <p>
     * Delegates to {@link #asOfJoin(Object, Collection, AsOfJoinMatch, Collection)}
     *
     * @param rightTable The right side table on the join.
     * @param columnsToMatch A comma separated list of match conditions ({@code "leftColumn<=rightColumn"},
     *        {@code "leftColumn<rightColumn"}, {@code "columnFoundInBoth"}).
     * @param columnsToAdd A comma separated list with the columns from the right side that need to be added to the left
     *        side as a result of the match.
     * @return a new table joined according to the specification in columnsToMatch and columnsToAdd
     */
    TOPS raj(TABLE rightTable, String columnsToMatch, String columnsToAdd);

    // -------------------------------------------------------------------------------------------

    TOPS asOfJoin(
            TABLE rightTable,
            Collection<? extends JoinMatch> exactMatches,
            AsOfJoinMatch asOfMatch,
            Collection<? extends JoinAddition> columnsToAdd);

    // -------------------------------------------------------------------------------------------

    /**
     * Perform a range join with {@code rightTable}. For each row in {@code this} Table, this operation joins
     * {@link Aggregation aggregations} over a <em>range</em> of responsive rows from {@code rightTable} according to
     * zero-or-more <em>exact join matches</em> and one <em>range join match</em>.
     * <p>
     * <h4>Matching Rules</h4>
     * <p>
     * The <em>exact join matches</em> identify possibly-responsive rows according to exactly matching values between
     * the <em>left exact match columns</em> and the <em>right exact match columns</em>, similar to other join
     * operations. The <em>range join match</em> bounds the beginning of the responsive range for a given output row by
     * the relationship between a <em>left start column</em> and a <em>right range column</em>, governed by the
     * <em>rangeStartRule</em>, and bounds the end of the responsive range for a given output row by the relationship
     * between a <em>left end column</em> and the <em><u>same</u> right range column</em>, governed by the
     * <em>rangeEndRule</em>.
     * <p>
     * <h4>Right Table Row-Inclusion Criteria and Relative Ordering Requirements</h4>
     * <p>
     * Rows from {@code rightTable} with {@code null} or {@code NaN} values for the <em>right range column</em> are
     * discarded; that is, they are never included in the responsive range for any output row. Within a group sharing
     * the same values for the <em>right exact match columns</em>, {@code rightTable} <em><u>must</u></em> be relatively
     * ordered (as if {@link #sort sorted}) according to the <em>right range column</em> for all rows that are not
     * discarded.
     * <p>
     * <h4>Special Cases</h4>
     * <p>
     * In order to produce aggregated output, it is required that the two relative match expressions define a range of
     * values to determine the responsive rows to aggregate. There are a few noteworthy special cases of ranges.
     * <dl>
     * <dt>empty range</dt>
     * <dd>An <em>empty</em> range occurs for any left row with no responsive right rows. That is, no non-{@code null},
     * non-{@code NaN} right rows were found using the exact join matches, or none were in range according to the range
     * join match.</dd>
     * <dt>single-value ranges</dt>
     * <dd>A <em>single-value</em> range is a range where the left row’s values for the left start column and left end
     * column are equal and both comparison operators are inclusive ({@code <=}). For a single-value range, only right
     * rows that share the left row's exact match values and whose right range column equals the single value are
     * included in the output aggregations. With {@code <-} or {@code ->}, if no right row equals the value, the
     * immediately preceding or following matching row is also included.</dd>
     * <dt>invalid ranges</dt>
     * <dd>An <em>invalid</em> range occurs in two scenarios: First, when the range is inverted, i.e. when the value of
     * the left start column is greater than the value of the left end column. Second, when either comparison operator
     * is exclusive ({@code <}) and the value in the left start column is equal to the value in the left end column
     * (because {@code value < value == false}). Specifying "allow preceding" or "allow following" for either rule will
     * not constitute an exception to either of these defined scenarios. For invalid ranges, the result row will be
     * {@code null} for all aggregation output columns.</dd>
     * <dt>undefined ranges</dt>
     * <dd>An <em>undefined</em> range occurs when either the left start column or the left end column is {@code NaN}.
     * For rows with an undefined range, the corresponding output values will be {@code null} (as with invalid
     * ranges).</dd>
     * <dt>Unbounded Ranges</dt>
     * <dd>A partially or fully <em>unbounded</em> range occurs when either the left start column or the left end column
     * is {@code null}. If the left start column value is {@code null} the range is unbounded at the beginning, and all
     * matched right rows will be included if they respect the match rule for the left end column. If the left end
     * column value is {@code null} the range is unbounded at the end, and all matched right rows will be included if
     * they respect the match rule for the left start column. If both the left start column and left end column values
     * are {@code null} the range is unbounded in both directions, and all matched right rows will be included.</dd>
     * </dl>
     *
     * @param rightTable The Table to join with
     * @param exactMatches Possibly-empty collection of {@link JoinMatch join matches} that dictate exact-match
     *        criteria. That is, rows from {@code rightTable} that might be responsive to rows from {@code this} Table
     *        will have identical values for the column pairs expressed by these matches.
     * @param rangeMatch Specifies the range match criteria for determining the responsive rows from {@code rightTable}
     *        for each row from {@code this} Table, within the buckets created by matching on the {@code exactMatches}
     * @param aggregations The {@link Aggregation aggregations} to perform over the responsive ranges from
     *        {@code rightTable} for each row from {@code this} Table
     * @return The result Table
     * @implNote At this time, implementations only support <em>static</em> (i.e. {@code !isRefreshing()}) Tables and
     *           {@link io.deephaven.api.agg.spec.AggSpecGroup group} aggregations. This operation remains under active
     *           development.
     */
    TOPS rangeJoin(
            TABLE rightTable,
            Collection<? extends JoinMatch> exactMatches,
            RangeJoinMatch rangeMatch,
            Collection<? extends Aggregation> aggregations);

    /**
     * Perform a range join with {@code rightTable}. For each row in {@code this} Table, this operation joins
     * {@link Aggregation aggregations} over a <em>range</em> of responsive rows from {@code rightTable} according to
     * zero-or-more <em>exact join matches</em> and one <em>range join match</em>. The operation is performed
     * identically to {@link #rangeJoin(Object, Collection, RangeJoinMatch, Collection)}, after parsing is applied to
     * the elements of {@code columnsToMatch} to produce the {@link JoinMatch exact join matches} and
     * {@link RangeJoinMatch range join match}.
     * <p>
     * <h4>{@code columnsToMatch} Parsing</h4>
     * <p>
     * The {@code columnsToMatch} argument is parsed as zero-or-more exact match expressions followed by a single range
     * match expression.
     * <p>
     * The exact match expressions are parsed as in other join operations. That is, each is either a column name that
     * both tables share or an equals-separated pairing of a left column name with a right column name.
     * <p>
     * For example:
     *
     * <pre>
     * "LeftColumn = RightColumn"
     * </pre>
     * 
     * or
     *
     * <pre>
     * "LeftColumn == RightColumn"
     * </pre>
     * <p>
     * The range match expression is expressed as a ternary logical expression, expressing the relationship between the
     * <em>left start column</em>, the <em>right range column</em>, and the <em>left end column</em>. Each column name
     * pair is separated by a logical operator, either {@code <} or {@code <=}. The entire expression may be preceded by
     * a left arrow {@code <-} and/or followed by a right arrow {@code ->}, which when paired with the {@code <=}
     * operator signify {@link RangeStartRule#LESS_THAN_OR_EQUAL_ALLOW_PRECEDING less than or equal (allow preceding)}
     * or {@link RangeEndRule#GREATER_THAN_OR_EQUAL_ALLOW_FOLLOWING greater than or equal (allow following)},
     * respectively.
     * <p>
     * Examples:
     * <ul>
     * <li>For {@link RangeStartRule#LESS_THAN less than} paired with {@link RangeEndRule#GREATER_THAN greater than}:
     *
     * <pre>
     * "leftStartColumn &lt; rightRangeColumn &lt; leftEndColumn"
     * </pre>
     *
     * </li>
     * <li>For {@link RangeStartRule#LESS_THAN_OR_EQUAL less than or equal} paired with
     * {@link RangeEndRule#GREATER_THAN_OR_EQUAL greater than or equal}:
     *
     * <pre>
     * "leftStartColumn &lt;= rightRangeColumn &lt;= leftEndColumn"
     * </pre>
     *
     * </li>
     * <li>For {@link RangeStartRule#LESS_THAN_OR_EQUAL_ALLOW_PRECEDING less than or equal (allow preceding)} paired
     * with {@link RangeEndRule#GREATER_THAN_OR_EQUAL_ALLOW_FOLLOWING greater than or equal (allow following)}:
     *
     * <pre>
     * "&lt;- leftStartColumn &lt;= rightRangeColumn &lt;= leftEndColumn -&gt;"
     * </pre>
     *
     * </li>
     * </ul>
     *
     * @param rightTable The Table to join with
     * @param columnsToMatch {@link String} expressions that will be parsed into {@link JoinMatch join matches}, a
     *        {@link RangeStartRule} and a {@link RangeEndRule}
     * @param aggregations The {@link Aggregation aggregations} to perform over the responsive ranges from
     *        {@code rightTable} for each row from {@code this} Table
     * @return The result Table
     * @implNote At this time, implementations only support <em>static</em> (i.e. {@code !isRefreshing()}) Tables and
     *           {@link io.deephaven.api.agg.spec.AggSpecGroup group} aggregations. This operation remains under active
     *           development.
     */
    TOPS rangeJoin(
            TABLE rightTable,
            Collection<String> columnsToMatch,
            Collection<? extends Aggregation> aggregations);

    // -------------------------------------------------------------------------------------------

    @ConcurrentMethod
    TOPS groupBy();

    @ConcurrentMethod
    TOPS groupBy(String... groupByColumns);

    @ConcurrentMethod
    TOPS groupBy(Collection<? extends ColumnName> groupByColumns);

    // -------------------------------------------------------------------------------------------

    @ConcurrentMethod
    TOPS aggAllBy(AggSpec spec);

    @ConcurrentMethod
    TOPS aggAllBy(AggSpec spec, String... groupByColumns);

    @ConcurrentMethod
    TOPS aggAllBy(AggSpec spec, ColumnName... groupByColumns);

    @ConcurrentMethod
    TOPS aggAllBy(AggSpec spec, Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produce an aggregated result by grouping all rows from {@code this} into a single group of rows and applying
     * {@code aggregation} to the result. The result table will have one row if {@code this} has one or more rows, or
     * else zero rows.
     *
     * @param aggregation The {@link Aggregation aggregation} to apply
     * @return A new table aggregating the rows of {@code this}
     */
    @ConcurrentMethod
    TOPS aggBy(Aggregation aggregation);

    /**
     * Produce an aggregated result by grouping all rows from {@code this} into a single group of rows and applying
     * {@code aggregations} to the result. The result table will have one row if {@code this} has one or more rows, or
     * else zero rows.
     *
     * @param aggregations The {@link Aggregation aggregations} to apply
     * @return A new table aggregating the rows of {@code this}
     */
    @ConcurrentMethod
    TOPS aggBy(Collection<? extends Aggregation> aggregations);

    /**
     * Produce an aggregated result by grouping all rows from {@code this} into a single group of rows and applying
     * {@code aggregations} to the result.
     *
     * @param aggregations The {@link Aggregation aggregations} to apply
     * @param preserveEmpty If {@code preserveEmpty == true}, the result table will always have one row. Otherwise, the
     *        result table will have one row if {@code this} has one or more rows, or else zero rows.
     * @return A new table aggregating the rows of {@code this}
     */
    @ConcurrentMethod
    TOPS aggBy(Collection<? extends Aggregation> aggregations, boolean preserveEmpty);

    /**
     * Produce an aggregated result by grouping {@code this} according to the {@code groupByColumns} and applying
     * {@code aggregation} to each resulting group of rows. The result table will have one row per group, ordered by the
     * <em>encounter order</em> within {@code this}, thereby ensuring that the row key for a given group never changes.
     * Groups that become empty will be removed from the result.
     *
     * @param aggregation The {@link Aggregation aggregation} to apply
     * @param groupByColumns The columns to group by
     * @return A new table aggregating the rows of {@code this}
     */
    @ConcurrentMethod
    TOPS aggBy(Aggregation aggregation, String... groupByColumns);

    /**
     * Produce an aggregated result by grouping {@code this} according to the {@code groupByColumns} and applying
     * {@code aggregation} to each resulting group of rows. The result table will have one row per group, ordered by the
     * <em>encounter order</em> within {@code this}, thereby ensuring that the row key for a given group never changes.
     * Groups that become empty will be removed from the result.
     *
     * @param aggregation The {@link Aggregation aggregation} to apply
     * @param groupByColumns The {@link ColumnName columns} to group by
     * @return A new table aggregating the rows of {@code this}
     */
    @ConcurrentMethod
    TOPS aggBy(Aggregation aggregation, Collection<? extends ColumnName> groupByColumns);

    /**
     * Produce an aggregated result by grouping {@code this} according to the {@code groupByColumns} and applying
     * {@code aggregations} to each resulting group of rows. The result table will have one row per group, ordered by
     * the <em>encounter order</em> within {@code this}, thereby ensuring that the row key for a given group never
     * changes. Groups that become empty will be removed from the result.
     *
     * @param aggregations The {@link Aggregation aggregations} to apply
     * @param groupByColumns The columns to group by
     * @return A new table aggregating the rows of {@code this}
     */
    @ConcurrentMethod
    TOPS aggBy(Collection<? extends Aggregation> aggregations, String... groupByColumns);

    /**
     * Produce an aggregated result by grouping {@code this} according to the {@code groupByColumns} and applying
     * {@code aggregations} to each resulting group of rows. The result table will have one row per group, ordered by
     * the <em>encounter order</em> within {@code this}, thereby ensuring that the row key for a given group never
     * changes. Groups that become empty will be removed from the result.
     *
     * @param aggregations The {@link Aggregation aggregations} to apply
     * @param groupByColumns The {@link ColumnName columns} to group by
     * @return A new table aggregating the rows of {@code this}
     */
    @ConcurrentMethod
    TOPS aggBy(Collection<? extends Aggregation> aggregations, Collection<? extends ColumnName> groupByColumns);

    /**
     * Produce an aggregated result by grouping {@code this} according to the {@code groupByColumns} and applying
     * {@code aggregations} to each resulting group of rows. The result table will have one row per group, ordered by
     * the <em>encounter order</em> within {@code this}, thereby ensuring that the row key for a given group never
     * changes.
     *
     * @param aggregations The {@link Aggregation aggregations} to apply
     * @param preserveEmpty Whether to keep result rows for groups that are initially empty or become empty as a result
     *        of updates. Each aggregation operator defines its own value for empty groups.
     * @param initialGroups A table whose distinct combinations of values for the {@code groupByColumns} should be used
     *        to create an initial set of aggregation groups. All other columns are ignored. This is useful in
     *        combination with {@code preserveEmpty == true} to ensure that particular groups appear in the result
     *        table, or with {@code preserveEmpty == false} to control the encounter order for a collection of groups
     *        and thus their relative order in the result. Changes to {@code initialGroups} are not expected or handled;
     *        if {@code initialGroups} is a refreshing table, only its contents at instantiation time will be used. If
     *        {@code initialGroups == null}, the result will be the same as if a table with no rows was supplied.
     * @param groupByColumns The {@link ColumnName columns} to group by
     * @return A new table aggregating the rows of {@code this}
     */
    @ConcurrentMethod
    TOPS aggBy(Collection<? extends Aggregation> aggregations, boolean preserveEmpty, TABLE initialGroups,
            Collection<? extends ColumnName> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * over the entire table.
     *
     * @param operation the operation to apply to the table.
     * @return a table with the same rowset, with the specified operation applied to the entire table
     */
    TOPS updateBy(UpdateByOperation operation);

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * over the entire table.
     *
     * @param control the {@link UpdateByControl control} to use when updating the table.
     * @param operation the operation to apply to the table.
     * @return a table with the same rowset, with the specified operation applied to the entire table
     */
    TOPS updateBy(UpdateByControl control, UpdateByOperation operation);

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * over the entire table.
     *
     * @param operations the operations to apply to the table.
     * @return a table with the same rowset, with the specified operations applied to the entire table.
     */
    TOPS updateBy(Collection<? extends UpdateByOperation> operations);

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * over the entire table.
     *
     * @param control the {@link UpdateByControl control} to use when updating the table.
     * @param operations the operations to apply to the table.
     * @return a table with the same rowset, with the specified operations applied to the entire table
     */
    TOPS updateBy(UpdateByControl control, Collection<? extends UpdateByOperation> operations);

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * for the row group (as determined by the {@code byColumns}).
     *
     * @param operation the operation to apply to the table.
     * @param byColumns the columns to group by before applying.
     * @return a table with the same rowSet, with the specified operation applied to each group defined by the
     *         {@code byColumns}
     */
    TOPS updateBy(UpdateByOperation operation, final String... byColumns);

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * for the row group (as determined by the {@code byColumns}).
     *
     * @param operation the operation to apply to the table.
     * @param control the {@link UpdateByControl control} to use when updating the table.
     * @param byColumns the columns to group by before applying.
     * @return a table with the same rowSet, with the specified operation applied to each group defined by the
     *         {@code byColumns}
     */
    TOPS updateBy(UpdateByControl control, UpdateByOperation operation, final String... byColumns);

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * for the row group (as determined by the {@code byColumns}).
     *
     * @param operations the operations to apply to the table.
     * @param byColumns the columns to group by before applying.
     * @return a table with the same rowSet, with the specified operations applied to each group defined by the
     *         {@code byColumns}
     */
    TOPS updateBy(Collection<? extends UpdateByOperation> operations, final String... byColumns);

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * for the row group (as determined by the {@code byColumns}).
     *
     * @param operations the operations to apply to the table.
     * @param byColumns the columns to group by before applying.
     * @return a table with the same rowSet, with the specified operations applied to each group defined by the
     *         {@code byColumns}
     */
    TOPS updateBy(Collection<? extends UpdateByOperation> operations, Collection<? extends ColumnName> byColumns);

    /**
     * Creates a table with additional columns calculated from window-based aggregations of columns in its parent. The
     * aggregations are defined by the {@code operations}, which support incremental aggregation over the corresponding
     * rows in the parent table. The aggregations will apply position or time-based windowing and compute the results
     * for the row group (as determined by the {@code byColumns}).
     *
     * @param control the {@link UpdateByControl control} to use when updating the table.
     * @param operations the operations to apply to the table.
     * @param byColumns the columns to group by before applying.
     * @return a table with the same rowSet, with the specified operations applied to each group defined by the
     *         {@code byColumns}
     */
    TOPS updateBy(UpdateByControl control, Collection<? extends UpdateByOperation> operations,
            Collection<? extends ColumnName> byColumns);

    // -------------------------------------------------------------------------------------------

    @ConcurrentMethod
    TOPS selectDistinct();

    @ConcurrentMethod
    TOPS selectDistinct(String... columns);

    @ConcurrentMethod
    TOPS selectDistinct(Collection<? extends Selectable> columns);

    // -------------------------------------------------------------------------------------------

    @ConcurrentMethod
    TOPS countBy(String countColumnName);

    @ConcurrentMethod
    TOPS countBy(String countColumnName, String... groupByColumns);

    @ConcurrentMethod
    TOPS countBy(String countColumnName, ColumnName... groupByColumns);

    @ConcurrentMethod
    TOPS countBy(String countColumnName, Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Returns the first row of the given table.
     */
    @ConcurrentMethod
    TOPS firstBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and retrieves the first for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS firstBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and retrieves the first for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS firstBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and retrieves the first for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS firstBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Returns the last row of the given table.
     */
    @ConcurrentMethod
    TOPS lastBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and retrieves the last for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS lastBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and retrieves the last for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS lastBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and retrieves the last for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS lastBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the minimum of each column.
     * <p>
     * When the input table is empty, zero output rows are produced.
     */
    @ConcurrentMethod
    TOPS minBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the min for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS minBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the min for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS minBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the min for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS minBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the maximum of each column.
     * <p>
     * When the input table is empty, zero output rows are produced.
     */
    @ConcurrentMethod
    TOPS maxBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the max for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy} }
     */
    @ConcurrentMethod
    TOPS maxBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the max for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy} }
     */
    @ConcurrentMethod
    TOPS maxBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the max for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy} }
     */
    @ConcurrentMethod
    TOPS maxBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the sum of each column.
     * <p>
     * When the input table is empty, zero output rows are produced.
     */
    @ConcurrentMethod
    TOPS sumBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sum for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS sumBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sum for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS sumBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sum for the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS sumBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the average of each column.
     * <p>
     * When the input table is empty, zero output rows are produced.
     */
    @ConcurrentMethod
    TOPS avgBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the average for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS avgBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the average for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS avgBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the average for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS avgBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the median of each column.
     * <p>
     * When the input table is empty, zero output rows are produced.
     */
    @ConcurrentMethod
    TOPS medianBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the median for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy} }
     */
    @ConcurrentMethod
    TOPS medianBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the median for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy} }
     */
    @ConcurrentMethod
    TOPS medianBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the median for the rest of the
     * fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy} }
     */
    @ConcurrentMethod
    TOPS medianBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the sample standard deviation of each column.
     * <p>
     * When the input table is empty, zero output rows are produced.
     * <p>
     * Sample standard deviation is computed using Bessel's correction
     * (https://en.wikipedia.org/wiki/Bessel%27s_correction), which ensures that the sample variance will be an unbiased
     * estimator of population variance.
     */
    @ConcurrentMethod
    TOPS stdBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sample standard deviation for
     * the rest of the fields
     * <p>
     * Sample standard deviation is computed using Bessel's correction
     * (https://en.wikipedia.org/wiki/Bessel%27s_correction), which ensures that the sample variance will be an unbiased
     * estimator of population variance.
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS stdBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sample standard deviation for
     * the rest of the fields
     * <p>
     * Sample standard deviation is computed using Bessel's correction
     * (https://en.wikipedia.org/wiki/Bessel%27s_correction), which ensures that the sample variance will be an unbiased
     * estimator of population variance.
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS stdBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sample standard deviation for
     * the rest of the fields
     * <p>
     * Sample standard deviation is computed using Bessel's correction
     * (https://en.wikipedia.org/wiki/Bessel%27s_correction), which ensures that the sample variance will be an unbiased
     * estimator of population variance.
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS stdBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the sample variance of each column.
     * <p>
     * When the input table is empty, zero output rows are produced.
     * <p>
     * Sample variance is computed using Bessel's correction (https://en.wikipedia.org/wiki/Bessel%27s_correction),
     * which ensures that the sample variance will be an unbiased estimator of population variance.
     */
    @ConcurrentMethod
    TOPS varBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sample variance for the rest of
     * the fields
     * <p>
     * Sample variance is computed using Bessel's correction (https://en.wikipedia.org/wiki/Bessel%27s_correction),
     * which ensures that the sample variance will be an unbiased estimator of population variance.
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS varBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sample variance for the rest of
     * the fields
     * <p>
     * Sample variance is computed using Bessel's correction (https://en.wikipedia.org/wiki/Bessel%27s_correction),
     * which ensures that the sample variance will be an unbiased estimator of population variance.
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS varBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the variance for the rest of the
     * fields
     * <p>
     * Sample variance is computed using Bessel's correction (https://en.wikipedia.org/wiki/Bessel%27s_correction),
     * which ensures that the sample variance will be an unbiased estimator of population variance.
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS varBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the absolute sum of each column.
     * <p>
     * When the input table is empty, zero output rows are produced.
     */
    @ConcurrentMethod
    TOPS absSumBy();

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sum of the absolute values for
     * the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS absSumBy(String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sum of the absolute values for
     * the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS absSumBy(ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the sum of the absolute values for
     * the rest of the fields
     *
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS absSumBy(Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Computes the weighted sum for all rows in the table using weightColumn for the rest of the fields
     * <p>
     * If the weight column is a floating point type, all result columns will be doubles. If the weight column is an
     * integral type, all integral input columns will have long results and all floating point input columns will have
     * double results.
     *
     * @param weightColumn the column to use for the weight
     */
    @ConcurrentMethod
    TOPS wsumBy(String weightColumn);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the weighted sum using weightColumn
     * for the rest of the fields
     * <p>
     * If the weight column is a floating point type, all result columns will be doubles. If the weight column is an
     * integral type, all integral input columns will have long results and all floating point input columns will have
     * double results.
     *
     * @param weightColumn the column to use for the weight
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS wsumBy(String weightColumn, String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the weighted sum using weightColumn
     * for the rest of the fields
     * <p>
     * If the weight column is a floating point type, all result columns will be doubles. If the weight column is an
     * integral type, all integral input columns will have long results and all floating point input columns will have
     * double results.
     *
     * @param weightColumn the column to use for the weight
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS wsumBy(String weightColumn, ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the weighted sum using weightColumn
     * for the rest of the fields
     * <p>
     * If the weight column is a floating point type, all result columns will be doubles. If the weight column is an
     * integral type, all integral input columns will have long results and all floating point input columns will have
     * double results.
     *
     * @param weightColumn the column to use for the weight
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS wsumBy(String weightColumn, Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Produces a single row table with the weighted average using weightColumn for the rest of the fields
     * <p>
     * When the input table is empty, zero output rows are produced.
     *
     * @param weightColumn the column to use for the weight
     */
    @ConcurrentMethod
    TOPS wavgBy(String weightColumn);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the weighted average using
     * weightColumn for the rest of the fields
     *
     * @param weightColumn the column to use for the weight
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS wavgBy(String weightColumn, String... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the weighted average using
     * weightColumn for the rest of the fields
     *
     * @param weightColumn the column to use for the weight
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS wavgBy(String weightColumn, ColumnName... groupByColumns);

    /**
     * Groups the data column according to <code>groupByColumns</code> and computes the weighted average using
     * weightColumn for the rest of the fields
     *
     * @param weightColumn the column to use for the weight
     * @param groupByColumns The grouping columns as in {@link TableOperations#groupBy}
     */
    @ConcurrentMethod
    TOPS wavgBy(String weightColumn, Collection<String> groupByColumns);

    // -------------------------------------------------------------------------------------------

    /**
     * Ungroups a table by expanding all columns of arrays or vectors into columns of singular values, creating one row
     * in the output table for each value in the columns to be ungrouped. Columns that are not ungrouped have their
     * values duplicated in each output row corresponding to a given input row. All arrays and vectors must be the same
     * size.
     *
     * @return the ungrouped table
     */
    TOPS ungroup();

    /**
     * Ungroups a table by expanding all columns of arrays or vectors into columns of singular values, creating one row
     * in the output table for each value in the columns to be ungrouped. Columns that are not ungrouped have their
     * values duplicated in each output row corresponding to a given input row.
     *
     * @param nullFill indicates if the ungrouped table should allow disparate sized arrays filling shorter columns with
     *        null values. If set to false, then all arrays should be the same length.
     * @return the ungrouped table
     */
    TOPS ungroup(boolean nullFill);

    /**
     * Ungroups a table by expanding columns of arrays or vectors into columns of singular values, creating one row in
     * the output table for each value in the columns to be ungrouped. Columns that are not ungrouped have their values
     * duplicated in each output row corresponding to a given input row. The arrays and vectors must be the same size.
     *
     * @param columnsToUngroup the columns to ungroup
     * @return the ungrouped table
     */
    TOPS ungroup(String... columnsToUngroup);

    /**
     * Ungroups a table by expanding columns of arrays or vectors into columns of singular values, creating one row in
     * the output table for each value in the columns to be ungrouped. Columns that are not ungrouped have their values
     * duplicated in each output row corresponding to a given input row.
     *
     * @param nullFill indicates if the ungrouped table should allow disparate sized arrays filling shorter columns with
     *        null values. If set to false, then all arrays should be the same length.
     * @param columnsToUngroup the columns to ungroup
     * @return the ungrouped table
     */
    TOPS ungroup(boolean nullFill, String... columnsToUngroup);

    /**
     * Ungroups a table by expanding columns of arrays or vectors into columns of singular values, creating one row in
     * the output table for each value in the columns to be ungrouped. Columns that are not ungrouped have their values
     * duplicated in each output row corresponding to a given input row.
     *
     * @param nullFill indicates if the ungrouped table should allow disparate sized arrays filling shorter columns with
     *        null values. If set to false, then all arrays should be the same length.
     * @param columnsToUngroup the columns to ungroup
     * @return the ungrouped table
     */
    TOPS ungroup(boolean nullFill, Collection<? extends ColumnName> columnsToUngroup);

    // -------------------------------------------------------------------------------------------

    /**
     * Creates a new table without the {@code columnNames} from {@code this}. Each of {@code columnNames} must be a
     * column of {@code this}; otherwise, the operation fails.
     *
     * @param columnNames the columns to drop
     * @return the table
     */
    @ConcurrentMethod
    TOPS dropColumns(String... columnNames);

    /**
     * Creates a new table without the {@code columnNames} from {@code this}. Each of {@code columnNames} must be a
     * column of {@code this}; otherwise, the operation fails.
     *
     * @param columnNames the columns to drop
     * @return the table
     */
    @ConcurrentMethod
    TOPS dropColumns(Collection<String> columnNames);

    /**
     * Creates a new table without the {@code columnNames} from {@code this}. Each of {@code columnNames} must be a
     * column of {@code this}; otherwise, the operation fails.
     *
     * @param columnNames the columns to drop
     * @return the table
     */
    @ConcurrentMethod
    TOPS dropColumns(ColumnName... columnNames);

    // -------------------------------------------------------------------------------------------

}
