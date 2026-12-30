---
title: AggSortedLast
---

`AggSortedLast` returns an aggregation that sorts each group in ascending order by the sort column or columns and outputs the last value of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes the sorted-last value separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

## Syntax

```groovy syntax
AggSortedLast(sortColumn, pairs...)
AggSortedLast(sortColumns, pairs...)
```

## Parameters

<ParamTable>
<Param name="sortColumn" type="String">

The column to sort by, in ascending order. `NaN` values sort last, so a row with a `NaN` sort value is selected. See the [sort order rules](../../../how-to-guides/sort.md#sort-order-rules). The sort column cannot be an array column, such as `int[]`.

</Param>
<Param name="sortColumns" type="Collection<? extends String>">

The sort column names. The aggregation sorts each group by these columns in ascending order, in the order given. `NaN` values sort last. None of them can be an array column.

</Param>
<Param name="pairs" type="String...">

The input/output column names for calculations. Pass at least one column. To apply a sorted-last aggregation to every column that isn't a key column, use [`aggAllBy`](./AggAllBy.md) with [`AggSpec.sortedLast`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedLast(java.lang.String...)) instead, for example `source.aggAllBy(AggSpec.sortedLast("Z"), "X")` after `import io.deephaven.api.agg.spec.AggSpec`.

- `"X"` outputs the last value in the `X` column for each group.
- `"Y = X"` outputs the last value in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the last value in the `X` column for each group, and outputs the last value in the `B` column for each group and renames it to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggSortedLast("Z", "X"), AggSortedFirst("Z", "X")])` throws an error, because both `AggSortedLast` and the [sorted-first](./AggSortedFirst.md) aggregation write column `X`. The example under [Examples](#examples) that combines `AggSortedLast` with [`AggMax`](./AggMax.md) renames both outputs to avoid this.

## Returns

An aggregation that outputs, for each group, the last value of each input column after sorting the group in ascending order by the sort column or columns. If several rows in a group share the largest sort value, the aggregation outputs the values from the one that appears last in the source table.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggSortedLast`

For each group, `AggSortedLast` returns the same value as a [`sort`](../sort/sort.md) operation followed by [`AggLast`](./AggLast.md), except on a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables). There, `sort` orders only the rows of the current update cycle, while `AggSortedLast` compares every row received since the operation started. Use `AggSortedLast` when the sort should apply only to this aggregation, for example to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single [`aggBy`](./aggBy.md) call, as in the example below that combines it with [`AggMax`](./AggMax.md). `AggSortedLast` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table. In a rollup, sort by a column that is not a key column, and include it in `pairs` under its own name, for example `AggSortedLast("Z", "X", "Z")`. If it is left out, the rollup can throw an error. Sorting by a key column can select the wrong row, so sort by a copy of that column instead.

## Examples

In this example, `AggSortedLast` returns the last `Y` value as sorted by `Z` and grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "R", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedLast("Z", "Y")], "X")
```

In this example, `AggSortedLast` returns the last `Y` value as sorted by `Z` and grouped by `X`, and renames the output column to `LastY`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "R", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedLast("Z", "LastY = Y")], "X")
```

In this example, `AggSortedLast` returns the last `Y` string and last `Z` integer, as sorted by `Z` and grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "R", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedLast("Z", "Y", "Z")], "X")
```

The sorted-last value of the sort column `Z` is each group's maximum.

In this example, `AggSortedLast` returns the last `Z` integer, as sorted by `Z` and grouped by `X` and `Y`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "R", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedLast("Z", "Z")], "X", "Y")
```

In this example, `AggSortedLast` returns the last `Y` string as sorted by `Z`, and [`AggMax`](./AggMax.md) returns the maximum `Z` integer, grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedLast
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "R", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedLast("Z", "SortedLastY = Y"), AggMax("MaxZ = Z")], "X")
```

In this example, `AggSortedLast` sorts each group of `X` in ascending order by `Z` and then by `Y`, returns the last `Y` value, and renames the output column to `LastY`. This example changes the `Z` values from the earlier examples so that two rows in group `A` share the largest `Z` value. The second sort column, `Y`, decides which of them comes last.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedLast

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "R", "Q", "O"),
    intCol("Z", 1, 2, 3, 1, 3, 3, 4, 1, 2),
)

result = source.aggBy([AggSortedLast(["Z", "Y"], "LastY = Y")], "X")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Sort table data](../../../how-to-guides/sort.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggAvg`](./AggAvg.md)
- [`AggLast`](./AggLast.md)
- [`AggMax`](./AggMax.md)
- [`AggSortedFirst`](./AggSortedFirst.md)
- [`AggSum`](./AggSum.md)
- [`intCol`](../create/intCol.md)
- [`lastBy`](./lastBy.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`stringCol`](../create/stringCol.md)
- [`AggSortedLast(String, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggSortedLast(java.lang.String,java.lang.String...))
- [`AggSortedLast(Collection, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggSortedLast(java.util.Collection,java.lang.String...))
- [`AggSpec.sortedLast` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedLast(java.lang.String...))
