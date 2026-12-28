---
title: partitionBy
---

`partitionBy` partitions a table into constituent tables (also called subtables) by the values in its key columns. The result is a [partitioned table](../../../how-to-guides/partitioned-tables.md) — a table whose rows each hold one constituent table and the key values that identify it. All constituent tables have the source table's columns, except for the key columns when `dropKeys` is `true`.

When the source table is refreshing, the partitioned table is too: a new key value adds a constituent table, and a constituent table is removed when all of its key's rows are removed.

> [!NOTE]
> `partitionBy` throws an `UnsupportedOperationException` when called on a [blink table](../../../conceptual/table-types.md#specialization-3-blink). To partition a blink table, see [Partition a blink table](../../../conceptual/table-types.md#partition-a-blink-table).

## Syntax

```
table.partitionBy(dropKeys, keyColumnNames...)
table.partitionBy(keyColumnNames...)
```

## Parameters

<ParamTable>
<Param name="dropKeys" type="boolean" optional>

Whether to drop key columns in the constituent tables. Omitting `dropKeys` keeps the key columns, the same as passing `false`.

</Param>
<Param name="keyColumnNames" type="String...">

The key column(s) by which to partition the table.

</Param>
</ParamTable>

## Returns

A [`PartitionedTable`](../../../how-to-guides/partitioned-tables.md) containing one constituent table for each unique combination of values in the `keyColumnNames` columns.

## When to use `partitionBy`

Use `partitionBy` when you want to work with each key's rows as a separate table: filter or transform every constituent table, merge them back together, or retrieve one by its key.

- To keep one row per key, with the other columns grouped into arrays, use [`groupBy`](./groupBy.md) instead.
- To compute aggregations and build the constituent tables in one pass, use [`partitionedAggBy`](./partitionedAggBy.md).

## Examples

The following example partitions a table into constituent tables using a single key column. After creating the [partitioned table](../../../how-to-guides/partitioned-tables.md), [`constituentFor`](../partitioned-tables/constituentFor.md) retrieves each constituent table by its key.

```groovy order=source,resultA,resultB,resultC
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X")

resultA = partitionedTable.constituentFor("A")
resultB = partitionedTable.constituentFor("B")
resultC = partitionedTable.constituentFor("C")
```

The following example partitions the same `source` table by two key columns, `X` and `Y`. Each key is a combination of an `X` value and a `Y` value, so [`constituentFor`](../partitioned-tables/constituentFor.md) takes one value for each key column.

```groovy order=source,resultAM
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X", "Y")

resultAM = partitionedTable.constituentFor("A", "M")
```

`resultAM` contains the two rows of `source` where `X` is `A` and `Y` is `M`.

The following example partitions the same `source` table by `X` with `dropKeys` set to `true`. Each constituent table contains only the `Y` and `Number` columns, because `X` is dropped. The partitioned table is still keyed by `X`, so [`constituentFor`](../partitioned-tables/constituentFor.md) retrieves a constituent table by its `X` value.

```groovy order=source,resultA
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy(true, "X")

resultA = partitionedTable.constituentFor("A")
```

## Related documentation

- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to group and ungroup data](../../../how-to-guides/grouping-data.md)
- [How to create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`constituentFor`](../partitioned-tables/constituentFor.md)
- [`constituents`](../partitioned-tables/constituents.md)
- [`aggBy`](./aggBy.md)
- [`groupBy`](./groupBy.md)
- [`partitionedAggBy`](./partitionedAggBy.md)
- [`ungroup`](./ungroup.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#partitionBy(boolean,java.lang.String...))
