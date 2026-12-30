---
title: sorted_last
---

`agg.sorted_last` returns an aggregation that sorts each group in ascending order by the `order_by` column and outputs the last value of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes the sorted-last value separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

## Syntax

```python syntax
sorted_last(order_by: str, cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="order_by" type="str">

The column to sort by, in ascending order. `NaN` values sort last, so a row with a `NaN` sort value is selected. See the [sort order rules](../../../how-to-guides/sort.md#sort-order-rules). The sort column cannot be an array column, such as `int[]`.

</Param>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `["X"]` outputs the last value in the `X` column for each group.
- `["Y = X"]` outputs the last value in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the last value in the `X` column for each group, and outputs the last value in the `B` column for each group and renames it to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.sorted_last(order_by="Z", cols=["X"]), agg.sorted_first(order_by="Z", cols=["X"])])` raises an error, because both `agg.sorted_last` and the [sorted-first](./AggSortedFirst.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that outputs, for each group, the last value of each input column after sorting the group in ascending order by the `order_by` column. If several rows in a group share the largest sort value, the aggregation outputs the values from the one that appears last in the source table.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.sorted_last`

For each group, `agg.sorted_last` returns the same value as a [`sort`](../sort/sort.md) operation followed by [`agg.last`](./AggLast.md), except on a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables). There, `sort` orders only the rows of the current update cycle, while `agg.sorted_last` compares every row received since the operation started. Use `agg.sorted_last` when the sort should apply only to this aggregation, for example to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single [`agg_by`](./aggBy.md) call, as the last example shows. `agg.sorted_last` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table. In a rollup, sort by a column that is not a key column, and include it in `cols` under its own name, for example `agg.sorted_last(order_by="Z", cols=["X", "Z"])`. If it is left out, the rollup can raise an error. Sorting by a key column can select the wrong row, so sort by a copy of that column instead.

## Examples

In this example, `agg.sorted_last` returns the last `Y` value as sorted by `Z` and grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "R", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.sorted_last(order_by="Z", cols=["Y"])], by=["X"])
```

In this example, `agg.sorted_last` returns the last `Y` value as sorted by `Z` and grouped by `X`, and renames the output column to `LastY`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "R", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.sorted_last(order_by="Z", cols=["LastY = Y"])], by=["X"])
```

In this example, `agg.sorted_last` returns the last `Y` string and last `Z` integer, as sorted by `Z` and grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "R", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.sorted_last(order_by="Z", cols=["Y", "Z"])], by=["X"])
```

The sorted-last value of the sort column `Z` is each group's maximum.

In this example, `agg.sorted_last` returns the last `Z` integer, as sorted by `Z` and grouped by `X` and `Y`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "R", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by([agg.sorted_last(order_by="Z", cols=["Z"])], by=["X", "Y"])
```

In this example, `agg.sorted_last` returns the last `Y` string as sorted by `Z`, and [`agg.max_`](./AggMax.md) returns the maximum `Z` integer, grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["N", "O", "P", "N", "P", "N", "R", "Q", "O"]),
        int_col("Z", [3, 2, 1, 1, 3, 1, 4, 1, 2]),
    ]
)

result = source.agg_by(
    [
        agg.sorted_last(order_by="Z", cols=["SortedLastY = Y"]),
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
- [`agg.last`](./AggLast.md)
- [`agg.max_`](./AggMax.md)
- [`agg.sorted_first`](./AggSortedFirst.md)
- [`agg.sum_`](./AggSum.md)
- [`int_col`](../create/intCol.md)
- [`last_by`](./lastBy.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.sorted_last)
