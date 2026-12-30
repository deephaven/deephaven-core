---
title: sorted_first
---

`agg.sorted_first` returns an aggregation that sorts each group in ascending order by the `order_by` column and outputs the first value of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes the sorted-first value separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

## Syntax

```python syntax
sorted_first(order_by: str, cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="order_by" type="str">

The column to sort by, in ascending order. Null values sort first, so a row with a null sort value is selected. See the [sort order rules](../../../how-to-guides/sort.md#sort-order-rules). The sort column cannot be an array column, such as `int[]`.

</Param>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `["X"]` outputs the first value in the `X` column for each group.
- `["Y = X"]` outputs the first value in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the first value in the `X` column for each group and the first value in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.sorted_first(order_by="Z", cols=["X"]), agg.sorted_last(order_by="Z", cols=["X"])])` raises an error, because both `agg.sorted_first` and the [sorted-last](./AggSortedLast.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that sorts each group in ascending order by the `order_by` column and outputs the first value of each input column.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.sorted_first`

For each group, `agg.sorted_first` returns the same value as a [`sort`](../sort/sort.md) operation followed by [`agg.first`](./AggFirst.md), except on a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables). There, `sort` orders only the rows of the current update cycle, while `agg.sorted_first` compares every row received since the operation started. Use `agg.sorted_first` when the sort should apply only to this aggregation, for example to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single [`agg_by`](./aggBy.md) call, as the last example shows. The sort is always ascending. To select the row with the largest sort value, use [`agg.sorted_last`](./AggSortedLast.md). `agg.sorted_first` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table. In a rollup, sort by a column that is not a key column, and include it in `cols` under its own name, for example `agg.sorted_first(order_by="Z", cols=["X", "Z"])`. If it is left out, the rollup can raise an error. Sorting by a key column can select the wrong row, so sort by a copy of that column instead.

## Examples

In this example, `agg.sorted_first` returns the first `Y` value as sorted by `Z` and grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.sorted_first(order_by="Z", cols=["Y"])], by=["X"])
```

When several rows in a group share the smallest `Z` value, the row that appears first in the source table is used. In group `A`, the rows with `Y` values `P` and `N` both have `Z = 1`. `P` appears first, so the result for `A` is `P`.

In this example, `agg.sorted_first` returns the first `Y` value as sorted by `Z` and grouped by `X`, and renames the output column to `FirstY`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.sorted_first(order_by="Z", cols=["FirstY = Y"])], by=["X"])
```

In this example, `agg.sorted_first` returns the first `Y` string and first `Z` integer, as sorted by `Z` and grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.sorted_first(order_by="Z", cols=["Y", "Z"])], by=["X"])
```

Because the sort column `Z` has no null values, its sorted-first value is each group's minimum.

In this example, `agg.sorted_first` returns the first `Z` integer, as sorted by `Z` and grouped by `X` and `Y`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.sorted_first(order_by="Z", cols=["Z"])], by=["X", "Y"])
```

In this example, the table is grouped by `X`. In each group, `agg.sorted_first` returns the first `Y` string as sorted by `Z`, and [`agg.max_`](./AggMax.md) returns the maximum `Z` integer.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by(
    [
        agg.sorted_first(order_by="Z", cols=["SortedFirstY = Y"]),
        agg.max_(cols=["MaxZ = Z"]),
    ],
    by=["X"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Sort table data](../../../how-to-guides/sort.md)
- [`agg_by`](./aggBy.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.first`](./AggFirst.md)
- [`agg.max_`](./AggMax.md)
- [`agg.sorted_last`](./AggSortedLast.md)
- [`agg.sum_`](./AggSum.md)
- [`first_by`](./firstBy.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.sorted_first)
