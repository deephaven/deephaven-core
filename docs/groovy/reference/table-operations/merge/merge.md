---
title: merge
slug: ./merge
---

`merge` combines one or more tables into one table by stacking them vertically.

## Syntax

```groovy syntax
merge(Table... tables)
merge(Collection<Table> tableCollection)
merge(List<Table> theList)
```

## Parameters

<ParamTable>
<Param name="tables" type="Table...">

Source tables to be merged, passed as separate arguments.

- Every non-null table must have the same column names and types, in any order. Otherwise, `merge` throws an [`IncompatibleTableDefinitionException`](/core/javadoc/io/deephaven/engine/table/TableDefinition.IncompatibleTableDefinitionException.html).
- `merge` skips `null` inputs.
- At least one input must be a non-null table. Otherwise, `merge` throws an `IllegalArgumentException`.

</Param>
<Param name="tableCollection" type="Collection<Table>">

A `Collection` of source tables to be merged. The same requirements as `tables` apply.

</Param>
<Param name="theList" type="List<Table>">

A `List` of source tables to be merged. A `List` is a `Collection`, so this overload behaves the same as `merge(tableCollection)`. The same requirements as `tables` apply.

</Param>
</ParamTable>

## Returns

A table with the source tables stacked one on top of the other. Rows from each source table stay together, in the order the tables are passed. The result's columns are in the order of the first table.

## When to use `merge`

Use `merge` to stack tables vertically when each source table's rows should stay together in the order the tables are passed. To combine tables that are each already sorted on a key column into one table sorted on that column, use [`mergeSorted`](./merge-sorted.md) instead. [`mergeSorted`](./merge-sorted.md) accepts only static tables, not [ticking](../../../conceptual/table-update-model.md) tables (tables that receive live updates). To merge the constituent tables of a [partitioned table](../../../how-to-guides/partitioned-tables.md), use [`PartitionedTable.merge`](../partitioned-tables/merge.md).

To place columns from two tables side by side rather than stacking rows, use a join. See [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md) and [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md).

## Ticking source tables

If a source table [ticks](../../../conceptual/table-update-model.md) (receives live updates), `merge` keeps its new rows with that table's other rows instead of adding them at the end of the result. To do this, the result reserves a range of [row keys](../../../conceptual/table-update-model.md#describing-table-updates) for each source table, in the order the tables are passed. When a source table outgrows its range, `merge` [shifts](../../../conceptual/table-update-model.md#shifts) the row keys of every table after it. Some downstream operations do extra work for each shifted row.

To minimize [shifting](../../../conceptual/table-update-model.md#shifts), pass static tables first, then slowly growing tables, and tables that grow without bound last.

## Examples

The following example stacks `source1` on top of `source2`.

```groovy order=source1,source2,result
source1 = newTable(stringCol("Letter", "A", "B", "D"), intCol("Number", 1, 2, 3))
source2 = newTable(stringCol("Letter", "C", "D", "E"), intCol("Number", 14, 15, 16))

result = merge(source1, source2)
```

`result` contains the three rows of `source1` followed by the three rows of `source2`. Both `D` rows appear, because `merge` does not remove duplicates.

The following example merges three tables by passing a `List` of tables instead of separate arguments.

```groovy order=source1,source2,source3,result
source1 = newTable(stringCol("Letter", "A", "B", "D"), intCol("Number", 1, 2, 3))
source2 = newTable(stringCol("Letter", "C", "D", "E"), intCol("Number", 14, 15, 16))
source3 = newTable(stringCol("Letter", "E", "F", "A"), intCol("Number", 22, 25, 27))

tableList = [source1, source2, source3]

result = merge(tableList)
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create static tables](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Merge tables](../../../how-to-guides/merge-tables.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [`col`](../create/col.md)
- [`intCol`](../create/intCol.md)
- [`mergeSorted`](./merge-sorted.md)
- [`newTable`](../create/newTable.md)
- [`PartitionedTable.merge`](../partitioned-tables/merge.md)
- [`stringCol`](../create/stringCol.md)
- [`IncompatibleTableDefinitionException` Javadoc](/core/javadoc/io/deephaven/engine/table/TableDefinition.IncompatibleTableDefinitionException.html)
- [`TableTools.merge` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#merge(java.util.Collection))
