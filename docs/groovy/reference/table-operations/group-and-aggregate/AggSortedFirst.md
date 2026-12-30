---
title: AggSortedFirst
---

`AggSortedFirst` returns an aggregation that sorts each group in ascending order by the sort column or columns and outputs the first value of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes the sorted-first value separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

## Syntax

```groovy syntax
AggSortedFirst(sortColumn, pairs...)
AggSortedFirst(sortColumns, pairs...)
```

## Parameters

<ParamTable>
<Param name="sortColumn" type="String">

The column to sort by, in ascending order. Null values sort first, so a row with a null sort value is selected. See the [sort order rules](../../../how-to-guides/sort.md#sort-order-rules). The sort column cannot be an array column, such as `int[]`.

</Param>
<Param name="sortColumns" type="Collection<? extends String>">

The columns to sort by, applied in the order given. Each sort is ascending, and null values sort first. None of them can be an array column.

</Param>
<Param name="pairs" type="String...">

The input/output column name pairs. Pass at least one column. To apply a sorted-first aggregation to every column that isn't a key column, use [`aggAllBy`](./AggAllBy.md) with [`AggSpec.sortedFirst`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedFirst(java.lang.String...)) instead, for example `source.aggAllBy(AggSpec.sortedFirst("Z"), "X")` after `import io.deephaven.api.agg.spec.AggSpec`.

- `"X"` outputs the first value in the `X` column for each group.
- `"Y = X"` outputs the first value in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the first value in the `X` column for each group and the first value in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggSortedFirst("Z", "X"), AggSortedLast("Z", "X")])` throws an error, because both `AggSortedFirst` and the [sorted-last](./AggSortedLast.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that sorts each group in ascending order by the sort column or columns and outputs the first value of each input column.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggSortedFirst`

For each group, `AggSortedFirst` returns the same value as a [`sort`](../sort/sort.md) operation followed by [`AggFirst`](./AggFirst.md), except on a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables). There, `sort` orders only the rows of the current update cycle, while `AggSortedFirst` compares every row received since the operation started. Use `AggSortedFirst` when the sort should apply only to this aggregation, for example to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single [`aggBy`](./aggBy.md) call, as the last example shows. The sort is always ascending. To select the row with the largest sort value, use [`AggSortedLast`](./AggSortedLast.md). `AggSortedFirst` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table. In a rollup, sort by a column that is not a key column, and include it in `pairs` under its own name, for example `AggSortedFirst("Z", "X", "Z")`. If it is left out, the rollup can throw an error. Sorting by a key column can select the wrong row, so sort by a copy of that column instead.

## Examples

In this example, `AggSortedFirst` returns the first `Y` value as sorted by `Z` and grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedFirst("Z", "Y")], "X")
```

When several rows in a group share the smallest `Z` value, the row that appears first in the source table is used. In group `A`, the rows with `Y` values `P` and `N` both have `Z = 1`. `P` appears first, so the result for `A` is `P`. The example that sorts by `Z` and then `Y` breaks this tie with a second sort column.

In this example, `AggSortedFirst` returns the first `Y` value as sorted by `Z` and grouped by `X`, and renames the output column to `FirstY`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedFirst("Z", "FirstY = Y")], "X")
```

In this example, `AggSortedFirst` returns the first `Y` string and first `Z` integer, as sorted by `Z` and grouped by `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedFirst("Z", "Y", "Z")], "X")
```

Because the sort column `Z` has no null values, its sorted-first value is each group's minimum.

In this example, `AggSortedFirst` returns the first `Z` integer, as sorted by `Z` and grouped by `X` and `Y`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedFirst("Z", "Z")], "X", "Y")
```

In this example, `AggSortedFirst` sorts by `Z` and then by `Y`, returns the first `Y` value for each group of `X`, and renames the output column to `FirstY`. In group `A`, the rows with `Y` values `P` and `N` both have `Z = 1`, so the second sort column decides: `N` sorts before `P`, and the result for `A` is `N` instead of `P`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedFirst

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedFirst(["Z", "Y"], "FirstY = Y")], "X")
```

In this example, the table is grouped by `X`. In each group, `AggSortedFirst` returns the first `Y` string as sorted by `Z`, and [`AggMax`](./AggMax.md) returns the maximum `Z` integer.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggSortedFirst
import static io.deephaven.api.agg.Aggregation.AggMax

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "N", "O", "P", "N", "P", "N", "", "Q", "O"),
    intCol("Z", 3, 2, 1, 1, 3, 1, 4, 1, 2),
)

result = source.aggBy([AggSortedFirst("Z", "SortedFirstY = Y"), AggMax("MaxZ = Z")], "X")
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
- [`AggFirst`](./AggFirst.md)
- [`AggMax`](./AggMax.md)
- [`AggSortedLast`](./AggSortedLast.md)
- [`AggSum`](./AggSum.md)
- [`firstBy`](./firstBy.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`stringCol`](../create/stringCol.md)
- [`AggSortedFirst(String, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggSortedFirst(java.lang.String,java.lang.String...))
- [`AggSortedFirst(Collection, String...)` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggSortedFirst(java.util.Collection,java.lang.String...))
- [`AggSpec.sortedFirst` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedFirst(java.lang.String...))
