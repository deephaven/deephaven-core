---
title: merge
slug: ./merge
---

`merge` combines one or more tables into one table by stacking them vertically.

## Syntax

```python syntax
merge(tables: Sequence[Table]) -> Table
```

## Parameters

<ParamTable>
<Param name="tables" type="Sequence[Table]">

Source tables to be merged.

- Every table must have the same column names and types, in any order. Otherwise, `merge` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).
- Every element must be a table. `None` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).
- At least one table is required.

</Param>
</ParamTable>

## Returns

A table with the source tables stacked one on top of the other. Rows from each source table stay together, in the order the tables are passed. The result's columns are in the order of the first table.

## When to use `merge`

Use `merge` to stack tables vertically when each source table's rows should stay together in the order the tables are passed. To combine tables that are each already sorted on a key column into one table sorted on that column, use [`merge_sorted`](./merge-sorted.md) instead. [`merge_sorted`](./merge-sorted.md) accepts only static tables, not [ticking](../../../conceptual/table-update-model.md) tables (tables that receive live updates). To merge the constituent tables of a [partitioned table](../../../how-to-guides/partitioned-tables.md), use [`PartitionedTable.merge`](../partitioned-tables/partitioned-table-merge.md).

To place columns from two tables side by side rather than stacking rows, use a join. See [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md) and [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md).

## Ticking source tables

If a source table [ticks](../../../conceptual/table-update-model.md) (receives live updates), `merge` keeps its new rows with that table's other rows instead of adding them at the end of the result. To do this, the result reserves a range of [row keys](../../../conceptual/table-update-model.md#describing-table-updates) for each source table, in the order the tables are passed. When a source table outgrows its range, `merge` [shifts](../../../conceptual/table-update-model.md#shifts) the row keys of every table after it. Some downstream operations do extra work for each shifted row.

To minimize [shifting](../../../conceptual/table-update-model.md#shifts), pass static tables first, then slowly growing tables, and tables that grow without bound last.

## Examples

The following example stacks `source1` on top of `source2`.

```python order=source1,source2,result
from deephaven import merge, new_table
from deephaven.column import int_col, string_col

source1 = new_table(
    [string_col("Letter", ["A", "B", "D"]), int_col("Number", [1, 2, 3])]
)
source2 = new_table(
    [string_col("Letter", ["C", "D", "E"]), int_col("Number", [14, 15, 16])]
)

result = merge([source1, source2])
```

`result` contains the three rows of `source1` followed by the three rows of `source2`. Both `D` rows appear, because `merge` does not remove duplicates.

The following example merges three tables by passing a tuple of tables. Any sequence of tables works, not only a list.

```python order=source1,source2,source3,result
from deephaven import merge, new_table
from deephaven.column import int_col, string_col

source1 = new_table(
    [string_col("Letter", ["A", "B", "D"]), int_col("Number", [1, 2, 3])]
)
source2 = new_table(
    [string_col("Letter", ["C", "D", "E"]), int_col("Number", [14, 15, 16])]
)
source3 = new_table(
    [string_col("Letter", ["E", "F", "A"]), int_col("Number", [22, 25, 27])]
)
table_tuple = (source1, source2, source3)

result = merge(table_tuple)
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create static tables](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Merge tables](../../../how-to-guides/merge-tables.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [`int_col`](../create/intCol.md)
- [`merge_sorted`](./merge-sorted.md)
- [`new_table`](../create/newTable.md)
- [`PartitionedTable.merge`](../partitioned-tables/partitioned-table-merge.md)
- [`string_col`](../create/stringCol.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`merge` Pydoc](/core/pydoc/code/deephaven.table_factory.html#deephaven.table_factory.merge)
- [`TableTools.merge` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#merge(java.util.Collection))
