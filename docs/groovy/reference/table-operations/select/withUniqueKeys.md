---
title: withUniqueKeys
---

The `withUniqueKeys` method returns a table with the specified columns marked as its key columns. The result also indicates that each combination of key values identifies exactly one row. It shares the underlying data and schema with the source table.

Key columns are metadata that consumers such as the Deephaven UI use to identify which rows represent the same real-world entity. They do not affect the table's data. `withUniqueKeys` records the key columns and their uniqueness in two table [attributes](../metadata/getAttributes.md) (named pieces of table metadata): `keyColumns` and `uniqueKeys`.

Use `withUniqueKeys` when the key columns form a true primary key. The Deephaven UI tracks a [selection by key value](../../../how-to-guides/keyed-row-selection.md). When `uniqueKeys` is set, it counts each selected key as one row, for example in the row count that the **Download CSV** dialog shows.

`withUniqueKeys` does not verify that the key values are actually unique. It only records that assumption for consumers of the table. If two rows share a key, the UI still counts them as one row.

If more than one row can share the same key values, use [`withKeys`](./withKeys.md) instead. Calling `withKeys` on a table that already has `uniqueKeys` set leaves `uniqueKeys` in place. To remove it, also call [`withoutAttributes`](../create/withoutAttributes.md) — for example, `table.withKeys(cols).withoutAttributes(["uniqueKeys"])`.

## Syntax

```groovy syntax
table.withUniqueKeys(columns...)
```

## Parameters

<ParamTable>
<Param name="columns" type="String...">

The key column name(s). At least one name is required, and every name must be an existing column in the source table.

</Param>
</ParamTable>

## Returns

A table that shares the underlying data and schema with the source table, with the `keyColumns` attribute set to the specified column names joined by commas (for example, `"Key1,Key2"`) and the `uniqueKeys` attribute set to `true`. If the source table already marks the same key columns, in the same order, as unique, `withUniqueKeys` returns the source table itself.

## Preserved through table operations

The following operations preserve the `keyColumns` and `uniqueKeys` attributes:

- [`where`](../filter/where.md), [`whereIn`](../filter/where-in.md), and [`whereNotIn`](../filter/where-not-in.md)
- [`sort`](../sort/sort.md) and [`sortDescending`](../sort/sort-descending.md)
- [`reverse`](../sort/reverse.md)
- [`flatten`](../create/flatten.md)
- [`updateView`](./update-view.md) (except as noted below) and [`lazyUpdate`](./lazy-update.md)
- [`naturalJoin`](../join/natural-join.md), [`exactJoin`](../join/exact-join.md), [`aj`](../join/aj.md), and [`raj`](../join/raj.md), which keep the left table's `keyColumns` and `uniqueKeys` and ignore the right table's

An `updateView` whose arguments are all bare names of existing columns, such as `updateView("Key1", "Value")`, is an exception. It drops both attributes when applied directly to a table that `withUniqueKeys`, [`withKeys`](./withKeys.md), [`withAttributes`](./withAttributes.md), [`withoutAttributes`](../create/withoutAttributes.md), or [`retainingAttributes`](./retainingAttributes.md) returns. It also drops them when applied to the result of `flatten` on a keyed table whose row set is already flat. A formula that copies or renames a column, such as `updateView("KeyCopy = Key1")`, keeps them.

[`wouldMatch`](../filter/would-match.md) does not reliably preserve the attributes. To keep them, call [`withKeys`](./withKeys.md) or `withUniqueKeys` on its result.

[`withAttributes`](./withAttributes.md) and [`withoutAttributes`](../create/withoutAttributes.md) are a separate case: they preserve every attribute that the call does not explicitly add or remove, so `keyColumns` and `uniqueKeys` survive unless the call names those attributes.

[`retainingAttributes`](./retainingAttributes.md) works the other way around. It drops every attribute except the ones named in its arguments, so `keyColumns` and `uniqueKeys` survive it only when that list includes them.

Most other operations, including [`select`](./select.md), [`update`](./update.md), [`view`](./view.md), [`join`](../join/join.md), and [`dropColumns`](./drop-columns.md), clear both attributes. Call `withKeys` or `withUniqueKeys` again on the result to restore them.

## Examples

In this example, each combination of `Key1` and `Key2` values appears in exactly one row of `uniqueKeyedTable`, so the key columns form a true primary key and the Deephaven UI counts each selected key as one row. Printing the table's attributes shows `keyColumns` and `uniqueKeys`.

```groovy order=:log
notKeyed = emptyTable(100).update("Key1 = i", "Key2 = i + 1", "Value = i * 2")
uniqueKeyedTable = notKeyed.withUniqueKeys("Key1", "Key2")
println uniqueKeyedTable.getAttributes()
```

![Unique keyed row selection](../../../assets/how-to/keyed-row-selection-unique.png)

## Related documentation

- [Keyed row selection](../../../how-to-guides/keyed-row-selection.md)
- [`withKeys`](./withKeys.md)
- [`withAttributes`](./withAttributes.md)
- [`withoutAttributes`](../create/withoutAttributes.md)
- [`retainingAttributes`](./retainingAttributes.md)
- [`getAttributes`](../metadata/getAttributes.md)
- [`where`](../filter/where.md)
- [`whereIn`](../filter/where-in.md)
- [`whereNotIn`](../filter/where-not-in.md)
- [`wouldMatch`](../filter/would-match.md)
- [`sort`](../sort/sort.md)
- [`sortDescending`](../sort/sort-descending.md)
- [`reverse`](../sort/reverse.md)
- [`flatten`](../create/flatten.md)
- [`updateView`](./update-view.md)
- [`lazyUpdate`](./lazy-update.md)
- [`naturalJoin`](../join/natural-join.md)
- [`exactJoin`](../join/exact-join.md)
- [`aj`](../join/aj.md)
- [`raj`](../join/raj.md)
- [`select`](./select.md)
- [`update`](./update.md)
- [`view`](./view.md)
- [`join`](../join/join.md)
- [`dropColumns`](./drop-columns.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#withUniqueKeys(java.lang.String...))
