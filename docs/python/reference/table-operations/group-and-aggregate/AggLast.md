---
title: last
---

`agg.last` returns an aggregation that computes the last value of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes the last value separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

The last value is the value in the last row of the group, in the order the rows appear in the source table. Row order decides which row is last, not values in the data such as timestamps. `agg.last` does not skip null values: the result is the last row's value even when that value is null. It works on columns of any type.

- **[Refreshing tables](../../../conceptual/table-types.md#standard-streaming-tables):** new rows can appear anywhere in row order, so the last row is not necessarily the row that arrived most recently. The result updates whenever a group's last row changes.
- **[Blink tables](../../../conceptual/table-types.md#specialization-3-blink):** the result keeps each group's last value from the most recent update that included that group, even after that row leaves the table. See [Specialized semantics for blink tables](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables).

## Syntax

```python syntax
last(cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `["X"]` outputs the last value in the `X` column for each group.
- `["Y = X"]` outputs the last value in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the last value in the `X` column for each group and the last value in the `B` column for each group, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.last(cols=["X"]), agg.first(cols=["X"])])` raises an error, because both `agg.last` and the [first](./AggFirst.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the last value of each input column for each group.

## When to use `agg.last`

Use `agg.last` in [`agg_by`](./aggBy.md) when the last value is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. To get the value from the row with the largest value in another column, use [`agg.sorted_last`](./AggSortedLast.md). If the source is not a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), you can also [sort](../sort/sort.md) by that column first. When the last value is the only aggregation you need and you want it for every column that isn't a key column, use [`last_by`](./lastBy.md), which needs no aggregation object. `agg.last` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table.

## Examples

In this example, `agg.last` returns the last `Y` value as grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.last(cols=["Y"])], by=["X"])
```

In this example, `agg.last` returns the last `Y` value as grouped by `X` and renames it to `Z`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.last(cols=["Z = Y"])], by=["X"])
```

In this example, `agg.last` returns the last `Y` string and last `Number` integer as grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.last(cols=["Y", "Number"])], by=["X"])
```

In this example, `agg.last` returns the last `Number` integer as grouped by `X` and `Y`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.last(cols=["Number"])], by=["X", "Y"])
```

In this example, [`agg.first`](./AggFirst.md) returns the first `Number` integer and `agg.last` returns the last `Number` integer, as grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by(
    [agg.first(cols=["FirstNumber = Number"]), agg.last(cols=["LastNumber = Number"])],
    by=["X"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.first`](./AggFirst.md)
- [`agg.sorted_last`](./AggSortedLast.md)
- [`agg.sum_`](./AggSum.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`int_col`](../create/intCol.md)
- [`last_by`](./lastBy.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.last)
