---
title: group
---

`agg.group` returns an aggregation that collects every value of each input column into a [vector](../../../conceptual/arrays-vs-vectors.md). Pass the aggregation to [`agg_by`](./aggBy.md), which produces one vector per input column, for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

The vectors include null values. Rows with a null key form their own group.

> [!NOTE]
> `agg.group` is not supported on [blink tables](../../../conceptual/table-types.md#specialization-3-blink). To group a blink table's rows, [convert it to an append-only table](../../../conceptual/table-types.md#create-an-append-only-table-from-a-blink-table) first.

## When to use `agg.group`

Use `agg.group` instead of [`group_by`](./groupBy.md) when the grouped vectors must come from the same [`agg_by`](./aggBy.md) call as other [aggregations](../../../conceptual/aggregations.md), or when only some columns should be grouped. [`group_by`](./groupBy.md) groups every column that is not a key column, while `agg.group` groups only the columns listed in `cols`.

`agg.group` also works as one of the aggregations passed to [`rollup`](../create/rollup.md), except on a blink table, and it is the only aggregation that [`range_join`](../join/range-join.md) accepts. In a range join, each group is the set of right-table rows in a left-table row's range.

## Syntax

```python syntax
group(cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) whose values are collected into vectors. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that is not a key column.

- `["X"]` outputs a [vector](../../../conceptual/arrays-vs-vectors.md) of all values in the `X` column for each group.
- `["Y = X"]` outputs a [vector](../../../conceptual/arrays-vs-vectors.md) of all values in the `X` column for each group, renamed to `Y`.
- `["X", "A = B"]` outputs a [vector](../../../conceptual/arrays-vs-vectors.md) of all values in the `X` column for each group and a [vector](../../../conceptual/arrays-vs-vectors.md) of all values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.group(cols=["X"]), agg.max_(cols=["X"])])` raises an error, because both `agg.group` and the [maximum](./AggMax.md) write column `X`. The `result_with_max` example below avoids this by renaming the outputs.

## Returns

An aggregation that produces one [vector](../../../conceptual/arrays-vs-vectors.md) per input column for each group, holding that column's values in the group.

## Examples

In this example, `agg.group` collects values into [vectors](../../../conceptual/arrays-vs-vectors.md) for each group:

- `result` holds a [vector](../../../conceptual/arrays-vs-vectors.md) of the values of `Y` for each value of `X`. The `Number` column is not listed in `cols`, so it does not appear in the result.
- `result_renamed` holds the same [vectors](../../../conceptual/arrays-vs-vectors.md) in an output column named `Z`.
- `result_two_cols` holds two [vectors](../../../conceptual/arrays-vs-vectors.md) for each value of `X`. The `Letters` column holds the values of `Y`, and the `Numbers` column holds the values of `Number`.
- `result_two_keys` holds a [vector](../../../conceptual/arrays-vs-vectors.md) of `Number` values for each combination of `X` and `Y`. The output column is named `Numbers`.
- `result_with_max` uses `agg.group` and [`agg.max_`](./AggMax.md) on the same `Number` column in one [`agg_by`](./aggBy.md) call. For each value of `X`, `Numbers` holds the [vector](../../../conceptual/arrays-vs-vectors.md) of `Number` values and `MaxNumber` holds the largest one.

The null value in `X` forms its own group, and the null values in `Y` stay in the [vectors](../../../conceptual/arrays-vs-vectors.md).

```python order=source,result,result_renamed,result_two_cols,result_two_keys,result_with_max
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", None]),
        string_col("Y", ["M", "N", None, "N", "P", "M", None, "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.group(cols=["Y"])], by=["X"])
result_renamed = source.agg_by([agg.group(cols=["Z = Y"])], by=["X"])
result_two_cols = source.agg_by(
    [agg.group(cols=["Letters = Y", "Numbers = Number"])], by=["X"]
)
result_two_keys = source.agg_by([agg.group(cols=["Numbers = Number"])], by=["X", "Y"])
result_with_max = source.agg_by(
    [agg.group(cols=["Numbers = Number"]), agg.max_(cols=["MaxNumber = Number"])],
    by=["X"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to group and ungroup data](../../../how-to-guides/grouping-data.md)
- [Arrays](../../query-language/types/arrays.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.avg`](./AggAvg.md)
- [`group_by`](./groupBy.md)
- [`int_col`](../create/intCol.md)
- [`agg.max_`](./AggMax.md)
- [`new_table`](../create/newTable.md)
- [`range_join`](../join/range-join.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [`agg.sum_`](./AggSum.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.group)
