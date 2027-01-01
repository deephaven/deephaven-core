---
title: "count_"
---

`agg.count_` returns an aggregation that computes the number of rows in each group. Pass the aggregation to [`agg_by`](./aggBy.md), which counts the rows separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

> [!NOTE]
> `count` is not a Python built-in, but `count_` ends in an underscore like [`sum_`](./AggSum.md), [`min_`](./AggMin.md), and [`max_`](./AggMax.md), whose names would otherwise shadow the Python built-in functions `sum`, `min`, and `max`.

## Syntax

```python syntax
count_(col: str) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="col" type="str">

The name of the output column that contains the number of rows in each group. The column has type `long`.

</Param>
</ParamTable>

## Returns

An aggregation that computes the number of rows in each group. On a refreshing table, the counts update as rows are added to or removed from each group. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.count_`

Use `agg.count_` when you need row counts alongside [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single [`agg_by`](./aggBy.md) call. When the count is the only result you need, [`count_by`](./countBy.md) produces the same per-group count without building an aggregation list. `agg.count_` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

[`agg_all_by`](./AggAllBy.md) applies one column aggregation to every non-key column. `agg.count_` counts the rows in each group instead of aggregating a column's values, so `agg_all_by` raises an error if you pass it `agg.count_`. Pass `agg.count_` to [`agg_by`](./aggBy.md) instead.

## Examples

In this example, `agg.count_` adds a `Count` column with the number of rows in each `X` group, and [`agg.avg`](./AggAvg.md) adds an `AvgNum` column with the average of `Number`. [`agg_by`](./aggBy.md) applies both aggregations.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by(
    [agg.count_(col="Count"), agg.avg(cols="AvgNum = Number")], by=["X"]
)
```

The `result` table has one row per `X` value: `A` has a `Count` of 3, `B` has 4, and `C` has 2.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`agg.avg`](./AggAvg.md)
- [`count_by`](./countBy.md)
- [`int_col`](../create/intCol.md)
- [`max_`](./AggMax.md)
- [`min_`](./AggMin.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [`sum_`](./AggSum.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.count_)
