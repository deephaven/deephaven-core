---
title: withKeys
---

The `withKeys` method returns a table that shares the underlying data and schema with the source table, but with the specified columns marked as its key columns.

Key columns are metadata that consumers such as the Deephaven UI use to identify which rows represent the same real-world entity. For example, the Deephaven UI tracks a [selection by key value](../../../how-to-guides/keyed-row-selection.md), so selecting one row selects every row that shares its key. Key columns do not affect the table's data. `withKeys` records them in the `keyColumns` [attribute](../metadata/getAttributes.md) (a named piece of table metadata). Multiple rows may share the same key column values. To also record that each combination of key values identifies exactly one row, use [`withUniqueKeys`](./withUniqueKeys.md) instead. In addition to `keyColumns`, `withUniqueKeys` sets the `uniqueKeys` attribute to `true`, but it does not verify that the keys are unique.

## Syntax

```groovy syntax
table.withKeys(columns...)
```

## Parameters

<ParamTable>
<Param name="columns" type="String...">

The key column name(s). At least one name is required, and every name must be an existing column in the source table.

</Param>
</ParamTable>

## Returns

A table that shares the underlying data and schema with the source table, with the `keyColumns` attribute set to the specified column names joined by commas (for example, `"Key1,Key2"`). If the source table already has the same key columns in the same order, `withKeys` returns the source table itself.

> [!NOTE]
> `withKeys` only sets `keyColumns`. It does not clear an existing `uniqueKeys` attribute. If the source table was previously marked with [`withUniqueKeys`](./withUniqueKeys.md), `uniqueKeys` remains `true` after calling `withKeys`, even though the new key columns may no longer be unique. To drop the record that the keys are unique, also remove `uniqueKeys` with [`withoutAttributes`](../create/withoutAttributes.md). For example, `table.withKeys(columns).withoutAttributes(["uniqueKeys"])` sets the key columns to `columns` and removes `uniqueKeys`.

## Preserved through table operations

The `keyColumns` and `uniqueKeys` attributes are preserved by:

- [`where`](../filter/where.md), [`whereIn`](../filter/where-in.md), and [`whereNotIn`](../filter/where-not-in.md)
- [`sort`](../sort/sort.md) and [`sortDescending`](../sort/sort-descending.md)
- [`reverse`](../sort/reverse.md)
- [`flatten`](../create/flatten.md)
- [`updateView`](./update-view.md) (except as noted below) and [`lazyUpdate`](./lazy-update.md)
- [`naturalJoin`](../join/natural-join.md), [`exactJoin`](../join/exact-join.md), [`aj`](../join/aj.md), and [`raj`](../join/raj.md), which keep the left table's `keyColumns` and `uniqueKeys` and ignore the right table's

An `updateView` whose arguments are all bare names of existing columns, such as `updateView("Key1", "Value")`, is an exception. It drops both attributes when applied directly to a table that `withKeys`, `withUniqueKeys`, [`withAttributes`](./withAttributes.md), [`withoutAttributes`](../create/withoutAttributes.md), or [`retainingAttributes`](./retainingAttributes.md) returns. It also drops them when applied to the result of `flatten` on a keyed table whose row set is already flat. A formula that copies or renames a column, such as `updateView("KeyCopy = Key1")`, keeps them.

[`wouldMatch`](../filter/would-match.md) does not reliably preserve the attributes. To keep them, call `withKeys` or [`withUniqueKeys`](./withUniqueKeys.md) on its result.

[`withAttributes`](./withAttributes.md) and [`withoutAttributes`](../create/withoutAttributes.md) are a separate case: they preserve every attribute that the call does not explicitly add or remove, so `keyColumns` and `uniqueKeys` survive unless the call names those attributes.

[`retainingAttributes`](./retainingAttributes.md) works the other way around. It drops every attribute except the ones named in its arguments, so `keyColumns` and `uniqueKeys` survive it only when that list includes them.

Most other operations, including [`select`](./select.md), [`update`](./update.md), [`view`](./view.md), [`join`](../join/join.md), and [`dropColumns`](./drop-columns.md), clear both attributes. Call `withKeys` or [`withUniqueKeys`](./withUniqueKeys.md) again on the result to restore them.

## Examples

In this example, `Key1` and `Key2` together form the key column set for `keyedTable`. The combination of their values repeats every six rows, so selecting a row in the Deephaven UI selects every sixth row: every row that shares its combination. Printing the table's attributes shows `keyColumns`.

```groovy order=:log
notKeyed = emptyTable(100).update("Key1 = i % 3", "Key2 = i % 2", "Value = i")
keyedTable = notKeyed.withKeys("Key1", "Key2")
println keyedTable.getAttributes()
```

![Keyed row selection](../../../assets/how-to/keyed-row-selection.png)

## Related documentation

- [Keyed row selection](../../../how-to-guides/keyed-row-selection.md)
- [`withUniqueKeys`](./withUniqueKeys.md)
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
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#withKeys(java.lang.String...))
