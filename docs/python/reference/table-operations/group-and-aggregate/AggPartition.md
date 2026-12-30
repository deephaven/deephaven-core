---
title: partition
---

`agg.partition` returns an [aggregation](/core/pydoc/code/deephaven.agg.html#deephaven.agg.Aggregation) that creates a subtable for each group. Pass the aggregation to [`agg_by`](./aggBy.md), which creates one subtable for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group. The output column holds the subtables, and each subtable contains the rows of the source table that belong to its group.

When the source table is refreshing, each subtable is refreshing too, and it updates as rows in its group are added, removed, or modified. The output column changes only when a group is added or removed. It never reports a modification, so to see changes within a group, listen to the subtables rather than to the [`agg_by`](./aggBy.md) result.

`agg.partition` raises an error in these cases:

- Passed to [`agg_all_by`](./AggAllBy.md).
- Used in a [rollup table](../../../how-to-guides/rollup-table.md).
- Used on a [blink table](../../../conceptual/table-types.md#specialization-3-blink). To partition a blink table's full history, convert it with [`blink_to_append_only`](../create/blink-to-append-only.md) first.
- Passed more than once in a single [`agg_by`](./aggBy.md) call.

## Syntax

```python syntax
partition(col: str, include_by_columns: bool = True) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="col" type="str">

The name of the output column that holds the subtables.

</Param>
<Param name="include_by_columns" type="bool" optional>

Whether each subtable includes the key columns, which are the columns passed as `by` to [`agg_by`](./aggBy.md). The default is `True`.

</Param>
</ParamTable>

## Returns

An [`Aggregation`](/core/pydoc/code/deephaven.agg.html#deephaven.agg.Aggregation). Passing it to [`agg_by`](./aggBy.md) adds a column of subtables to the result, with one subtable per group.

## When to use `agg.partition`

Choose between `agg.partition` and the related partitioning methods by the result you need:

- Use `agg.partition` inside [`agg_by`](./aggBy.md) when each group's rows should appear as a subtable in the same result row as other aggregated values for that group, such as a [count](./AggCount.md) or a [sum](./AggSum.md).
- Use [`partition_by`](./partitionBy.md) to split a table into subtables with no other aggregations. It returns a [partitioned table](../../../how-to-guides/partitioned-tables.md).
- Use [`partitioned_agg_by`](./partitionedAggBy.md) to get the [`agg_by`](./aggBy.md) result as a [partitioned table](../../../how-to-guides/partitioned-tables.md). To set the name of its constituent column, or to leave the key columns out of each constituent, pass an `agg.partition` aggregation in its `aggs`.

A subtable extracted from an `agg.partition` column, as in the [example](#examples), is a Java table object, not a Python [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table). When code needs a group's rows as a Python [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table), use [`partitioned_agg_by`](./partitionedAggBy.md). Its [`get_constituent`](../partitioned-tables/get-constituent.md) method and [`constituent_tables`](../partitioned-tables/metadata-methods.md#constituent_tables) property return Python [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) objects.

## Examples

In this example, `agg.partition` creates a column of subtables named `Subtables`, one per group of `Letter`, next to a `Count` column from [`agg.count_`](./AggCount.md). Each subtable contains the rows of `source` for that letter, and the `result` table has one row for each letter.

The example extracts each subtable twice, so you can use whichever library the rest of your code uses:

- [`to_numpy`](../../numpy/to-numpy.md) returns a [NumPy](https://numpy.org/) array of subtables.
- [`to_pandas`](../../pandas/to-pandas.md) returns a [pandas](https://pandas.pydata.org/) DataFrame of subtables. The [`to_pandas`](../../pandas/to-pandas.md) call passes `dtype_backend=None` so that it reads the column directly instead of converting the table through pyarrow, which the default `numpy_nullable` backend does.

The last line uses [`partitioned_agg_by`](./partitionedAggBy.md) and [`get_constituent`](../partitioned-tables/get-constituent.md) to get the subtable for `A` as a Python [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table), as described in [When to use `agg.partition`](#when-to-use-aggpartition).

```python order=source,result,np_result_a,np_result_b,pd_result_a,pd_result_b,pt_result_a
from deephaven import pandas as dhpd
from deephaven import numpy as dhnp
from deephaven import empty_table
from deephaven import agg

source = empty_table(20).update(["X = i", "Letter = (X % 2 == 0) ? `A` : `B`"])

result = source.agg_by(
    aggs=[agg.count_(col="Count"), agg.partition(col="Subtables")], by=["Letter"]
)

np_subtables = dhnp.to_numpy(result, ["Subtables"])

np_result_a = np_subtables[0][0]
np_result_b = np_subtables[1][0]

pd_subtables = dhpd.to_pandas(result, ["Subtables"], dtype_backend=None)

pd_result_a = pd_subtables["Subtables"][0]
pd_result_b = pd_subtables["Subtables"][1]

pt_result_a = source.partitioned_agg_by(
    aggs=[agg.count_(col="Count")], by=["Letter"]
).get_constituent("A")
```

Because `include_by_columns` defaults to `True`, each subtable contains both the `X` and `Letter` columns.

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [Create a hierarchical rollup table programmatically](../../../how-to-guides/rollup-table.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`blink_to_append_only`](../create/blink-to-append-only.md)
- [`constituent_tables`](../partitioned-tables/metadata-methods.md#constituent_tables)
- [`count_`](./AggCount.md)
- [`empty_table`](../create/emptyTable.md)
- [`get_constituent`](../partitioned-tables/get-constituent.md)
- [`partition_by`](./partitionBy.md)
- [`partitioned_agg_by`](./partitionedAggBy.md)
- [`sum_`](./AggSum.md)
- [`to_numpy`](../../numpy/to-numpy.md)
- [`to_pandas`](../../pandas/to-pandas.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.partition)
