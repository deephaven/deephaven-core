---
title: constituentFor
---

`constituentFor` returns the constituent table of a [partitioned table](../../../how-to-guides/partitioned-tables.md) that has the given key values. A constituent table is one of the tables that a partitioned table holds.

> [!NOTE]
> If [`constituentChangesPermitted`](./constituentChangesPermitted.md) returns `true`, this method can return a different result each time it is called.

## Syntax

```groovy syntax
constituentFor(keyColumnValues...)
```

## Parameters

<ParamTable>
<Param name="keyColumnValues" type="Object...">

The key values of the constituent table to return. Give one value for each key column, in the order of [`keyColumnNames`](./keyColumnNames.md). To match a null key when there is only one key column, pass `(Object) null`.

</Param>
</ParamTable>

## Returns

The matching constituent [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html), or `null` if no constituent has the given key values. A value whose type does not match its key column can also return `null`, such as an integer for a `String` column. If the constituent is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), the enclosing [liveness scope](../../../conceptual/liveness-scope-concept.md) manages it.

The method throws an exception in the following cases:

- `IllegalArgumentException` if the number of values is not the same as the number of key columns, or if a numeric key column cannot represent the value, such as a `String` or `1.5` for an `int` column.
- `UnsupportedOperationException` if more than one constituent has the given key values. This does not happen for a partitioned table created with [`partitionBy`](../group-and-aggregate/partitionBy.md), because its keys are always unique. [`uniqueKeys`](./uniqueKeys.md) returns whether a partitioned table guarantees unique keys.

## Examples

The following example partitions `source` by the `X` column, then gets the constituent where `X` is `A`.

```groovy order=result,source
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X")

result = partitionedTable.constituentFor("A")
```

The following example partitions `source` by two key columns, then gets the constituent where `X` is `A` and `Y` is `M`.

```groovy order=result,source
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

partitionedTable = source.partitionBy("X", "Y")

result = partitionedTable.constituentFor("A", "M")
```

## Related documentation

- [Liveness scopes](../../../conceptual/liveness-scope-concept.md)
- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`constituentChangesPermitted`](./constituentChangesPermitted.md)
- [`constituents`](./constituents.md)
- [`intCol`](../create/intCol.md)
- [`keyColumnNames`](./keyColumnNames.md)
- [`newTable`](../create/newTable.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`stringCol`](../create/stringCol.md)
- [`uniqueKeys`](./uniqueKeys.md)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#constituentFor(java.lang.Object...))
