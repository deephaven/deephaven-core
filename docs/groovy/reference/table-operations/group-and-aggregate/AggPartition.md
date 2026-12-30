---
title: AggPartition
---

`AggPartition` returns an [`Aggregation`](/core/javadoc/io/deephaven/api/agg/Aggregation.html) that creates a subtable for each group. Pass the aggregation to [`aggBy`](./aggBy.md), which creates one subtable for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. The output column holds the subtables, and each subtable contains the rows of the source table that belong to its group.

When the source table is refreshing, each subtable is refreshing too, and it updates as rows in its group are added, removed, or modified. The output column changes only when a group is added or removed. It never reports a modification, so to see changes within a group, listen to the subtables rather than to the [`aggBy`](./aggBy.md) result.

`AggPartition` throws an error in these cases:

- Passed to [`aggAllBy`](./AggAllBy.md), which takes an [`AggSpec`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html) rather than an [`Aggregation`](/core/javadoc/io/deephaven/api/agg/Aggregation.html).
- Used in a [rollup table](../../../how-to-guides/rollup-table.md).
- Used on a [blink table](../../../conceptual/table-types.md#specialization-3-blink). To partition a blink table's full history, convert it with [`blinkToAppendOnly`](../create/blink-to-append-only.md) first.
- Passed more than once in a single [`aggBy`](./aggBy.md) call.

## Syntax

```groovy syntax
AggPartition(resultColumn)
AggPartition(resultColumn, includeGroupByColumns)
```

## Parameters

<ParamTable>
<Param name="resultColumn" type="String">

The name of the output column that holds the subtables.

</Param>
<Param name="includeGroupByColumns" type="boolean" optional>

Whether each subtable includes the key columns, which are the columns passed to [`aggBy`](./aggBy.md). The default value is `true`.

</Param>
</ParamTable>

## Returns

A [`Partition`](/core/javadoc/io/deephaven/api/agg/Partition.html) [`Aggregation`](/core/javadoc/io/deephaven/api/agg/Aggregation.html). Passing it to [`aggBy`](./aggBy.md) adds a column of subtables to the result, with one subtable per group.

## When to use `AggPartition`

Choose between `AggPartition` and the related partitioning methods by the result you need:

- Use `AggPartition` inside [`aggBy`](./aggBy.md) when each group's rows should appear as a subtable in the same result row as other aggregated values for that group, such as a [count](./AggCount.md) or a [sum](./AggSum.md).
- Use [`partitionBy`](./partitionBy.md) to split a table into subtables with no other aggregations. It returns a [partitioned table](../../../how-to-guides/partitioned-tables.md).
- Use [`partitionedAggBy`](./partitionedAggBy.md) to get the [`aggBy`](./aggBy.md) result as a [partitioned table](../../../how-to-guides/partitioned-tables.md). To set the name of its constituent column, or to leave the key columns out of each constituent, include an `AggPartition` in its aggregations.

## Examples

In this example, `AggPartition` creates a column of subtables named `Subtables`, one per group of `Letter`, next to a `Count` column from [`AggCount`](./AggCount.md). Each subtable contains the rows of `source` for that letter, and the `result` table has one row for each letter.

To extract a subtable, the example calls [`getColumnSource`](../metadata/getColumnSource.md) to get the [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) for `Subtables`, then calls [`get`](/core/javadoc/io/deephaven/engine/table/ElementSource.html#get(long)) with a row key. In this static `result` table, the rows for `A` and `B` have row keys `0` and `1`.

```groovy order=source,result,resultA,resultB
import static io.deephaven.api.agg.Aggregation.AggCount
import static io.deephaven.api.agg.Aggregation.AggPartition

source = emptyTable(20).update("X = i", "Letter = (X % 2 == 0) ? `A` : `B`")

result = source.aggBy([AggCount("Count"), AggPartition("Subtables")], "Letter")

columnSource = result.getColumnSource("Subtables")

resultA = columnSource.get(0)
resultB = columnSource.get(1)
```

Because `includeGroupByColumns` defaults to `true`, each subtable contains both the `X` and `Letter` columns.

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [How to create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [Create a hierarchical rollup table programmatically](../../../how-to-guides/rollup-table.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggCount`](./AggCount.md)
- [`AggSum`](./AggSum.md)
- [`blinkToAppendOnly`](../create/blink-to-append-only.md)
- [`emptyTable`](../create/emptyTable.md)
- [`getColumnSource`](../metadata/getColumnSource.md)
- [`partitionBy`](./partitionBy.md)
- [`partitionedAggBy`](./partitionedAggBy.md)
- [`update`](../select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggPartition(java.lang.String))
