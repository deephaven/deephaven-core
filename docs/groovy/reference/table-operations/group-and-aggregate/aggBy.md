---
title: aggBy
---

`aggBy` groups the rows of a table and applies one or more aggregations to each group. The result has one row for each group.

> [!WARNING]
> Aggregation keys consume memory for as long as the result table exists, even after all rows with those keys are removed from the source table. Avoid including unnecessary columns in grouping keys, especially if they contain a high number of unique values.

## Syntax

```groovy syntax
aggBy(aggregation)
aggBy(aggregation, groupByColumns...)
aggBy(aggregation, groupByColumns)
aggBy(aggregations)
aggBy(aggregations, preserveEmpty)
aggBy(aggregations, groupByColumns...)
aggBy(aggregations, groupByColumns)
aggBy(aggregations, preserveEmpty, initialGroups, groupByColumns)
```

## Parameters

<ParamTable>
<Param name="aggregation" type="Aggregation">

The aggregation to apply to each group. For the available aggregations, see `aggregations`.

</Param>
<Param name="aggregations" type="Collection<? extends Aggregation>">

The aggregations to apply to each group. The following aggregations are available:

- [`AggAbsSum`](./AggAbsSum.md)
- [`AggApproxPct`](./AggApproxPct.md)
- [`AggAvg`](./AggAvg.md)
- [`AggCount`](./AggCount.md)
- [`AggCountDistinct`](./AggCountDistinct.md)
- [`AggCountWhere`](./AggCountWhere.md)
- [`AggDistinct`](./AggDistinct.md)
- [`AggFirst`](./AggFirst.md)
- [`AggFormula`](./AggFormula.md)
- [`AggGroup`](./AggGroup.md)
- [`AggLast`](./AggLast.md)
- [`AggMax`](./AggMax.md)
- [`AggMed`](./AggMed.md)
- [`AggMin`](./AggMin.md)
- [`AggPartition`](./AggPartition.md)
- [`AggPct`](./AggPct.md)
- [`AggSortedFirst`](./AggSortedFirst.md)
- [`AggSortedLast`](./AggSortedLast.md)
- [`AggStd`](./AggStd.md)
- [`AggSum`](./AggSum.md)
- [`AggUnique`](./AggUnique.md)
- [`AggVar`](./AggVar.md)
- [`AggWAvg`](./AggWAvg.md)
- [`AggWSum`](./AggWSum.md)

The [`Aggregation`](/core/javadoc/io/deephaven/api/agg/Aggregation.html) Javadoc also lists specialized aggregations that do not have a reference page.

</Param>
<Param name="groupByColumns" type="String...">

The names of the key columns to group by. With no key columns, `aggBy` aggregates the whole table as one group, so the result has at most one row. It has no rows when the source table is empty and `preserveEmpty` is `false`, unless the source is a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables) that has already received rows.

</Param>
<Param name="groupByColumns" type="Collection<? extends ColumnName>">

The key columns to group by, as a collection of [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects. The overload that takes `initialGroups` accepts key columns only in this form.

</Param>
<Param name="preserveEmpty" type="boolean">

Whether to keep result rows for groups that are initially empty or become empty as a result of updates. Each aggregation operator defines its own value for empty groups. The default is `false`.

</Param>
<Param name="initialGroups" type="Table">

A table whose distinct combinations of values in the `groupByColumns` columns define an initial set of aggregation groups. All other columns are ignored.

- With `preserveEmpty == true`, every group in this table appears in the result, even when no rows in the source table match it.
- With `preserveEmpty == false`, this table sets the encounter order of its groups, which is the order in which groups are first seen. Groups from this table that match rows in the source table come first in the result, in the order they first appear in this table. The result omits groups with no matching rows.

When `initialGroups` is not `null`, `groupByColumns` must name at least one key column, and `initialGroups` must contain each key column with a type compatible with the source table's column.

Deephaven does not track changes to `initialGroups`. If `initialGroups` is a [refreshing](../../../conceptual/table-types.md) table, `aggBy` uses only its contents at the time of the call.

If `initialGroups` is `null`, the result is the same as for a table with no rows.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or `aggBy` throws a `Duplicate output columns found` error. For example, `table.aggBy([AggSum("X"), AggAvg("X")])` throws an error, because both the [sum](./AggSum.md) and the [average](./AggAvg.md) aggregations write column `X`. To avoid the error, rename the results, as in `table.aggBy([AggSum("SumX = X"), AggAvg("AvgX = X")])`.

## Returns

A new table with the key columns and the results of the specified aggregations.

On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started, so groups stay in the result after the source table empties.

## Examples

The following example uses [`AggFirst`](./AggFirst.md) to get the first `Y` value for each value of `X`:

```groovy test-set=1 order=source,result
import static io.deephaven.api.agg.Aggregation.AggFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214)
)

result = source.aggBy(AggFirst("Y"), "X")
```

The following example applies two aggregations to the `Number` column. For each value of `X`, [`AggGroup`](./AggGroup.md) collects the values into an [array](../../query-language/types/arrays.md), and [`AggMax`](./AggMax.md) returns the maximum value:

```groovy test-set=1 order=resultMultiple
import static io.deephaven.api.agg.Aggregation.AggGroup
import static io.deephaven.api.agg.Aggregation.AggMax

resultMultiple = source.aggBy([AggGroup("Numbers = Number"), AggMax("MaxNumber = Number")], "X")
```

The following example omits `groupByColumns`, so [`AggSum`](./AggSum.md) and [`AggAvg`](./AggAvg.md) aggregate the whole table into one row:

```groovy test-set=1 order=resultTotal
import static io.deephaven.api.agg.Aggregation.AggAvg
import static io.deephaven.api.agg.Aggregation.AggSum

resultTotal = source.aggBy([AggSum("Total = Number"), AggAvg("Average = Number")])
```

The following example passes an `initialGroups` table that lists `C`, `D`, and `A`. `source` has no rows for `D`:

- In `preserved`, all three initial groups come first, in the order `initialGroups` lists them, followed by `B`. `D` has a null `Total`.
- In `dropped`, `D` does not appear. `C` and `A` still come before `B`.

```groovy test-set=1 order=preserved,dropped,initialGroups
import static io.deephaven.api.agg.Aggregation.AggSum

initialGroups = newTable(stringCol("X", "C", "D", "A"))
keyColumns = [ColumnName.of("X")]

preserved = source.aggBy([AggSum("Total = Number")], true, initialGroups, keyColumns)
dropped = source.aggBy([AggSum("Total = Number")], false, initialGroups, keyColumns)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Arrays](../../query-language/types/arrays.md)
- [`AggAbsSum`](./AggAbsSum.md)
- [`AggApproxPct`](./AggApproxPct.md)
- [`AggAvg`](./AggAvg.md)
- [`AggCount`](./AggCount.md)
- [`AggCountDistinct`](./AggCountDistinct.md)
- [`AggCountWhere`](./AggCountWhere.md)
- [`AggDistinct`](./AggDistinct.md)
- [`AggFirst`](./AggFirst.md)
- [`AggFormula`](./AggFormula.md)
- [`AggGroup`](./AggGroup.md)
- [`AggLast`](./AggLast.md)
- [`AggMax`](./AggMax.md)
- [`AggMed`](./AggMed.md)
- [`AggMin`](./AggMin.md)
- [`AggPartition`](./AggPartition.md)
- [`AggPct`](./AggPct.md)
- [`AggSortedFirst`](./AggSortedFirst.md)
- [`AggSortedLast`](./AggSortedLast.md)
- [`AggStd`](./AggStd.md)
- [`AggSum`](./AggSum.md)
- [`AggUnique`](./AggUnique.md)
- [`AggVar`](./AggVar.md)
- [`AggWAvg`](./AggWAvg.md)
- [`AggWSum`](./AggWSum.md)
- [`newTable`](../create/newTable.md)
- [`partitionedAggBy`](./partitionedAggBy.md)
- [`aggBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#aggBy(io.deephaven.api.agg.Aggregation))
- [`Aggregation` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
