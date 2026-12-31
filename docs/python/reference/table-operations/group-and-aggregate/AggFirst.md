---
title: first
---

`agg.first` returns an aggregation that computes the first value of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes the first value separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

The first value is the value in the first row of the group, in the order the rows appear in the source table, even when that value is null. When the source table ticks, the result updates whenever a group's first row changes. On a [blink table](../../../conceptual/table-types.md#specialization-3-blink), the result keeps the first value seen since the aggregation started, even after that row leaves the table. See [Specialized semantics for blink tables](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables).

## Syntax

```python syntax
first(cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that is not a key column.

- `["X"]` outputs the first value in the `X` column for each group.
- `["Y = X"]` outputs the first value in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the first value in the `X` column for each group, and the first value in the `B` column for each group renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.first(cols=["X"]), agg.last(cols=["X"])])` raises an error, because both `agg.first` and the [last](./AggLast.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the first value of each input column for each group.

## When to use `agg.first`

Use `agg.first` in [`agg_by`](./aggBy.md) when the first value is one of several [aggregations](../../../how-to-guides/combined-aggregations.md) computed for the same groups. To take the first value by the order of a sort column instead of source-table order, use [`agg.sorted_first`](./AggSortedFirst.md). When the first value is the only aggregation you need and you want it for every column that is not a key column, use [`first_by`](./firstBy.md), which needs no aggregation object. `agg.first` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table.

## Examples

In this example, [`agg_by`](./aggBy.md) uses `agg.first` to return the first `Y` value for each group of `X`.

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

result = source.agg_by([agg.first(cols=["Y"])], by=["X"])
```

In this example, `agg.first` returns the first `Y` value (renamed to `Z`), as grouped by `X`.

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

result = source.agg_by([agg.first(cols=["Z = Y"])], by=["X"])
```

In this example, `agg.first` returns the first `Y` string and first `Number` integer, as grouped by `X`.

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

result = source.agg_by([agg.first(cols=["Y", "Number"])], by=["X"])
```

In this example, `agg.first` returns the first `Number` integer, as grouped by `X` and `Y`.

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

result = source.agg_by([agg.first(cols=["Number"])], by=["X", "Y"])
```

For the `A`/`M` group, the result is `55`, the first of the group's two rows, not the smaller value `50`.

In this example, `agg.first` and [`agg.last`](./AggLast.md) return the first and last `Number` values for each group of `X`. The aggregations rename their outputs to `FirstNumber` and `LastNumber`, so the result does not contain two columns named `Number`.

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
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.last`](./AggLast.md)
- [`agg.sorted_first`](./AggSortedFirst.md)
- [`first_by`](./firstBy.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.first)
