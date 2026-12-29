---
title: agg_by
---

`agg_by` groups the rows of a table and applies one or more aggregations to each group. The result has one row for each group.

> [!WARNING]
> Aggregation keys consume memory for as long as the result table exists, even after all rows with those keys are removed from the source table. Avoid including unnecessary columns in grouping keys, especially if they contain a high number of unique values.

## Syntax

```python syntax
agg_by(
    aggs: Aggregation | Sequence[Aggregation],
    by: str | Sequence[str] | None = None,
    preserve_empty: bool = False,
    initial_groups: Table | None = None,
) -> Table
```

## Parameters

<ParamTable>
<Param name="aggs" type="Aggregation | Sequence[Aggregation]">

The aggregation(s) to apply to each group. The following aggregations are available:

- [`agg.abs_sum`](./AggAbsSum.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.count_`](./AggCount.md)
- [`agg.count_distinct`](./AggCountDistinct.md)
- [`agg.count_where`](./AggCountWhere.md)
- [`agg.distinct`](./AggDistinct.md)
- [`agg.first`](./AggFirst.md)
- [`agg.formula`](./AggFormula.md)
- [`agg.group`](./AggGroup.md)
- [`agg.last`](./AggLast.md)
- [`agg.max_`](./AggMax.md)
- [`agg.median`](./AggMed.md)
- [`agg.min_`](./AggMin.md)
- [`agg.partition`](./AggPartition.md)
- [`agg.pct`](./AggPct.md)
- [`agg.sorted_first`](./AggSortedFirst.md)
- [`agg.sorted_last`](./AggSortedLast.md)
- [`agg.std`](./AggStd.md)
- [`agg.sum_`](./AggSum.md)
- [`agg.unique`](./AggUnique.md)
- [`agg.var`](./AggVar.md)
- [`agg.weighted_avg`](./AggWAvg.md)
- [`agg.weighted_sum`](./AggWSum.md)

</Param>
<Param name="by" type="str | Sequence[str] | None" optional>

The names of the key columns to group by. The default is `None`, which aggregates the whole table as one group, so the result has at most one row. It has no rows when the source table is empty and `preserve_empty` is `False`, unless the source is a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables) that has already received rows.

</Param>
<Param name="preserve_empty" type="bool" optional>

Whether to keep result rows for groups that are initially empty or become empty as a result of updates. Each aggregation operator defines its own value for empty groups. The default is `False`.

</Param>
<Param name="initial_groups" type="Table | None" optional>

A table whose distinct combinations of values in the key column(s) define an initial set of aggregation groups. All other columns are ignored.

- With `preserve_empty=True`, every group in this table appears in the result, even when no rows in the source table match it.
- With `preserve_empty=False`, this table sets the encounter order of its groups, which is the order in which groups are first seen. Groups from this table that match rows in the source table come first in the result, in the order they first appear in this table. The result omits groups with no matching rows.

When `initial_groups` is not `None`, `by` must name at least one key column, and `initial_groups` must contain each key column with a type compatible with the source table's column.

Deephaven does not track changes to this table. If this table is [refreshing](../../../conceptual/table-types.md), `agg_by` uses only its contents at the time of the call.

The default is `None`, which produces the same result as a table with no rows.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or `agg_by` raises a `Duplicate output columns found` error. For example, `table.agg_by([agg.sum_("X"), agg.avg("X")])` raises an error, because both the [sum](./AggSum.md) and the [average](./AggAvg.md) aggregations write column `X`. To avoid the error, rename the results, as in `table.agg_by([agg.sum_("SumX = X"), agg.avg("AvgX = X")])`.

## Returns

A new table with the key columns and the results of the aggregations in `aggs`.

On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started, so groups stay in the result after the source table empties.

## Examples

The following example uses [`agg.first`](./AggFirst.md) to get the first `Y` value for each value of `X`:

```python test-set=1 order=source,result
from deephaven import agg, new_table
from deephaven.column import int_col, string_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by(agg.first("Y"), by="X")
```

The following example applies two aggregations to the `Number` column. For each value of `X`, [`agg.group`](./AggGroup.md) collects the values into an [array](../../query-language/types/arrays.md), and [`agg.max_`](./AggMax.md) returns the maximum value:

```python test-set=1 order=result_multiple
result_multiple = source.agg_by(
    [agg.group("Numbers = Number"), agg.max_("MaxNumber = Number")], by="X"
)
```

The following example omits `by`, so [`agg.sum_`](./AggSum.md) and [`agg.avg`](./AggAvg.md) aggregate the whole table into one row:

```python test-set=1 order=result_total
result_total = source.agg_by([agg.sum_("Total = Number"), agg.avg("Average = Number")])
```

The following example passes an `initial_groups` table that lists `C`, `D`, and `A`. `source` has no rows for `D`:

- In `preserved`, all three initial groups come first, in the order `initial_groups` lists them, followed by `B`. `D` has a null `Total`.
- In `dropped`, `D` does not appear. `C` and `A` still come before `B`.

```python test-set=1 order=preserved,dropped,initial_groups
initial_groups = new_table([string_col("X", ["C", "D", "A"])])

preserved = source.agg_by(
    agg.sum_("Total = Number"),
    by="X",
    preserve_empty=True,
    initial_groups=initial_groups,
)

dropped = source.agg_by(
    agg.sum_("Total = Number"),
    by="X",
    preserve_empty=False,
    initial_groups=initial_groups,
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Arrays](../../query-language/types/arrays.md)
- [`agg.abs_sum`](./AggAbsSum.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.count_`](./AggCount.md)
- [`agg.count_distinct`](./AggCountDistinct.md)
- [`agg.count_where`](./AggCountWhere.md)
- [`agg.distinct`](./AggDistinct.md)
- [`agg.first`](./AggFirst.md)
- [`agg.formula`](./AggFormula.md)
- [`agg.group`](./AggGroup.md)
- [`agg.last`](./AggLast.md)
- [`agg.max_`](./AggMax.md)
- [`agg.median`](./AggMed.md)
- [`agg.min_`](./AggMin.md)
- [`agg.partition`](./AggPartition.md)
- [`agg.pct`](./AggPct.md)
- [`agg.sorted_first`](./AggSortedFirst.md)
- [`agg.sorted_last`](./AggSortedLast.md)
- [`agg.std`](./AggStd.md)
- [`agg.sum_`](./AggSum.md)
- [`agg.unique`](./AggUnique.md)
- [`agg.var`](./AggVar.md)
- [`agg.weighted_avg`](./AggWAvg.md)
- [`agg.weighted_sum`](./AggWSum.md)
- [`new_table`](../create/newTable.md)
- [`partitioned_agg_by`](./partitionedAggBy.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.agg_by)
