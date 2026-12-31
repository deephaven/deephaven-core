---
title: agg_all_by
---

`agg_all_by` groups a table's rows by its key columns and applies one [aggregation](../../../conceptual/aggregations.md) to every column that is not a key column. The result has one row for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation). When you pass no key columns, the whole table is one group.

## Syntax

```python syntax
agg_all_by(agg: Aggregation, by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="agg" type="Aggregation">

The aggregation to apply to every column that is not a key column, created with a function from [`deephaven.agg`](/core/pydoc/code/deephaven.agg.html#module-deephaven.agg). See [Accepted aggregations](#accepted-aggregations). `agg_all_by` ignores the aggregation's `cols` argument.

`agg_all_by` raises an error for these [aggregations](../../../conceptual/aggregations.md):

- [`agg.count_`](./AggCount.md)
- [`agg.count_where`](./AggCountWhere.md)
- [`agg.partition`](./AggPartition.md)
- [`agg.formula`](./AggFormula.md) without `formula_param`

`agg_all_by` accepts [`agg.formula`](./AggFormula.md) with `formula_param`, but that form is deprecated. Instead, pass [`agg_by`](./aggBy.md) one [`agg.formula`](./AggFormula.md) per column, each naming its output and input columns, such as `agg.formula("Number = median(Number)")`.

</Param>
<Param name="by" type="str | Sequence[str] | None" optional>

The key column name or names. Set to `None` by default, which aggregates all rows into a single group.

</Param>
</ParamTable>

## Returns

A new table with one row per group. It holds the key columns and one column for each other source column. Each of those columns keeps its source name and holds that column's aggregated value. With [`agg.weighted_avg`](./AggWAvg.md) or [`agg.weighted_sum`](./AggWSum.md), the result leaves out the weight column. Most aggregations also leave out the hidden columns that hold [table formatting](../../../how-to-guides/format-columns.md). The exceptions, which keep them, are [`agg.distinct`](./AggDistinct.md), [`agg.first`](./AggFirst.md), [`agg.last`](./AggLast.md), [`agg.max_`](./AggMax.md), [`agg.min_`](./AggMin.md), [`agg.sorted_first`](./AggSortedFirst.md), [`agg.sorted_last`](./AggSortedLast.md), and [`agg.unique`](./AggUnique.md).

`agg_all_by` raises an error if:

- No columns remain to aggregate.
- The aggregation does not support a column's type, such as [`agg.avg`](./AggAvg.md) on a string column.
- The aggregation names a column that the table does not have, such as a weight or sort column.

## Accepted aggregations

`agg_all_by` accepts the aggregations that these [`deephaven.agg`](/core/pydoc/code/deephaven.agg.html#module-deephaven.agg) functions create:

- [`agg.abs_sum`](./AggAbsSum.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.count_distinct`](./AggCountDistinct.md)
- [`agg.distinct`](./AggDistinct.md)
- [`agg.first`](./AggFirst.md)
- [`agg.formula`](./AggFormula.md) with `formula_param` (deprecated)
- [`agg.group`](./AggGroup.md)
- [`agg.last`](./AggLast.md)
- [`agg.max_`](./AggMax.md)
- [`agg.median`](./AggMed.md)
- [`agg.min_`](./AggMin.md)
- [`agg.pct`](./AggPct.md)
- [`agg.sorted_first`](./AggSortedFirst.md)
- [`agg.sorted_last`](./AggSortedLast.md)
- [`agg.std`](./AggStd.md)
- [`agg.sum_`](./AggSum.md)
- [`agg.unique`](./AggUnique.md)
- [`agg.var`](./AggVar.md)
- [`agg.weighted_avg`](./AggWAvg.md)
- [`agg.weighted_sum`](./AggWSum.md)

## When to use `agg_all_by`

Use `agg_all_by` to apply the same [aggregation](../../../conceptual/aggregations.md) to every column that is not a key column, keeping the original column names. To apply different [aggregations](../../../conceptual/aggregations.md) to different columns, or to rename the output columns, use [`agg_by`](./aggBy.md).

## Examples

In this example, `agg_all_by` uses [`agg.median`](./AggMed.md) to return the [median](./AggMed.md) of each column that is not a key column (`Y` and `Number`), grouped by `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col(
            "X",
            [
                "A",
                "B",
                "A",
                "C",
                "B",
                "A",
                "B",
                "B",
                "A",
                "A",
                "B",
                "A",
                "C",
                "B",
                "A",
                "B",
                "B",
                "C",
            ],
        ),
        string_col(
            "Y",
            [
                "M",
                "N",
                "M",
                "N",
                "N",
                "M",
                "O",
                "P",
                "N",
                "M",
                "N",
                "M",
                "N",
                "N",
                "M",
                "O",
                "P",
                "N",
            ],
        ),
        int_col(
            "Number",
            [
                55,
                76,
                55,
                130,
                230,
                50,
                76,
                137,
                214,
                55,
                76,
                55,
                130,
                230,
                50,
                76,
                137,
                214,
            ],
        ),
    ]
)

result = source.agg_all_by(agg=agg.median(), by="X")
```

Group `B` has an even number of rows, so its `Number` median is the average of the two middle values, 106.5.

In this example, `agg_all_by` uses [`agg.pct`](./AggPct.md) to return the 99th [percentile](./AggPct.md) of each column. For the string columns `X` and `Y`, the percentile is taken in sort order. Because `by` is not set, the result has one row.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col(
            "X",
            [
                "A",
                "B",
                "A",
                "C",
                "B",
                "A",
                "B",
                "B",
                "A",
                "A",
                "B",
                "A",
                "C",
                "B",
                "A",
                "B",
                "B",
                "C",
            ],
        ),
        string_col(
            "Y",
            [
                "M",
                "N",
                "M",
                "N",
                "N",
                "M",
                "O",
                "P",
                "N",
                "M",
                "N",
                "M",
                "N",
                "N",
                "M",
                "O",
                "P",
                "N",
            ],
        ),
        int_col(
            "Number",
            [
                55,
                76,
                55,
                130,
                230,
                50,
                76,
                137,
                214,
                55,
                76,
                55,
                130,
                230,
                50,
                76,
                137,
                214,
            ],
        ),
    ]
)

result = source.agg_all_by(agg=agg.pct(0.99))
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Apply color formatting to columns](../../../how-to-guides/format-columns.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`int_col`](../create/intCol.md)
- [`agg_by`](./aggBy.md)
- [`agg.median`](./AggMed.md)
- [`agg.pct`](./AggPct.md)
- [`agg.count_`](./AggCount.md)
- [`agg.count_where`](./AggCountWhere.md)
- [`agg.partition`](./AggPartition.md)
- [`agg.formula`](./AggFormula.md)
- [`agg.weighted_avg`](./AggWAvg.md)
- [`agg.weighted_sum`](./AggWSum.md)
- [`agg.abs_sum`](./AggAbsSum.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.count_distinct`](./AggCountDistinct.md)
- [`agg.distinct`](./AggDistinct.md)
- [`agg.first`](./AggFirst.md)
- [`agg.group`](./AggGroup.md)
- [`agg.last`](./AggLast.md)
- [`agg.max_`](./AggMax.md)
- [`agg.min_`](./AggMin.md)
- [`agg.sorted_first`](./AggSortedFirst.md)
- [`agg.sorted_last`](./AggSortedLast.md)
- [`agg.std`](./AggStd.md)
- [`agg.sum_`](./AggSum.md)
- [`agg.unique`](./AggUnique.md)
- [`agg.var`](./AggVar.md)
- [`deephaven.agg` Pydoc](/core/pydoc/code/deephaven.agg.html#module-deephaven.agg)
- [`agg_all_by` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.agg_all_by)
