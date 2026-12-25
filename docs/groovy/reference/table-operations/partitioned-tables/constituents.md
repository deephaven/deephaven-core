---
title: constituents
---

`constituents` returns the current constituent tables of a [partitioned table](../../../how-to-guides/partitioned-tables.md). Constituent tables are the tables that a partitioned table holds.

> [!NOTE]
> If [`constituentChangesPermitted`](./constituentChangesPermitted.md) returns `true`, this method can return a different result each time it is called.

## Syntax

```groovy syntax
constituents()
```

## Parameters

This method takes no parameters.

## Returns

An array of [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) objects, in the order of the rows in the underlying [`table`](./table.md). The enclosing [liveness scope](../../../conceptual/liveness-scope-concept.md) manages any constituents that are [refreshing](../../../conceptual/table-types.md#standard-streaming-tables).

## Examples

The following example partitions `source` by the `Key` column, which has three unique values, and gets the three constituent tables.

```groovy order=source,result0,result1,result2
source = emptyTable(10).update('Key = i % 3', 'Value = i')

partitionedTable = source.partitionBy('Key')

result = partitionedTable.constituents()

result0 = result[0]
result1 = result[1]
result2 = result[2]
```

## Related documentation

- [Liveness scopes](../../../conceptual/liveness-scope-concept.md)
- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`constituentChangesPermitted`](./constituentChangesPermitted.md)
- [`constituentFor`](./constituentFor.md)
- [`emptyTable`](../create/emptyTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`table`](./table.md)
- [`update`](../select/update.md)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#constituents())
