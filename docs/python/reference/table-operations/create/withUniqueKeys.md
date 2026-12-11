---
title: with_unique_keys
---

The `with_unique_keys` method returns a table with the specified columns marked as its key columns. The result also indicates that each combination of key values identifies exactly one row. It shares the underlying data and schema with the source table.

Key columns are metadata that consumers such as the Deephaven UI use to identify which rows represent the same real-world entity. They do not affect the table's data. `with_unique_keys` records the key columns and their uniqueness in two table [attributes](../metadata/attributes.md) (named pieces of table metadata): `keyColumns` and `uniqueKeys`.

Use `with_unique_keys` when the key columns form a true primary key. The Deephaven UI tracks a [selection by key value](../../../how-to-guides/keyed-row-selection.md). When `uniqueKeys` is set, it counts each selected key as one row, for example in the row count that the **Download CSV** dialog shows.

`with_unique_keys` does not verify that the key values are actually unique. It only records that assumption for consumers of the table. If two rows share a key, the UI still counts them as one row.

If more than one row can share the same key values, use [`with_keys`](./withKeys.md) instead. Calling `with_keys` on a table that already has `uniqueKeys` set leaves `uniqueKeys` in place. To remove it, also call [`without_attributes`](./withoutAttributes.md) — for example, `table.with_keys(cols).without_attributes("uniqueKeys")`.

## Syntax

```python syntax
with_unique_keys(cols: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The key column name(s). At least one name is required, and every name must be an existing column in the source table.

</Param>
</ParamTable>

## Returns

A table that shares the underlying data and schema with the source table, with the `keyColumns` attribute set to the specified column names joined by commas (for example, `"Key1,Key2"`) and the `uniqueKeys` attribute set to `True`. If the source table already marks the same key columns, in the same order, as unique, the result is backed by the source table itself.

## Preserved through table operations

The following operations preserve the `keyColumns` and `uniqueKeys` attributes:

- [`where`](../filter/where.md), [`where_in`](../filter/where-in.md), [`where_not_in`](../filter/where-not-in.md), and [`where_one_of`](../filter/where-one-of.md)
- [`sort`](../sort/sort.md) and [`sort_descending`](../sort/sort-descending.md)
- [`reverse`](../sort/reverse.md)
- [`flatten`](../select/flatten.md)
- [`update_view`](../select/update-view.md) (except as noted below) and [`lazy_update`](../select/lazy-update.md)
- [`natural_join`](../join/natural-join.md), [`exact_join`](../join/exact-join.md), [`aj`](../join/aj.md), and [`raj`](../join/raj.md), which keep the left table's `keyColumns` and `uniqueKeys` and ignore the right table's

An `update_view` whose arguments are all bare names of existing columns, such as `update_view(["Key1", "Value"])`, is an exception. It drops both attributes when applied directly to a table that `with_unique_keys`, [`with_keys`](./withKeys.md), [`with_attributes`](./withAttributes.md), or [`without_attributes`](./withoutAttributes.md) returns. It also drops them when applied to the result of `flatten` on a keyed table whose row set is already flat. A formula that copies or renames a column, such as `update_view("KeyCopy = Key1")`, keeps them.

[`with_attributes`](./withAttributes.md) and [`without_attributes`](./withoutAttributes.md) are a separate case: they preserve every attribute that the call does not explicitly add or remove, so `keyColumns` and `uniqueKeys` survive unless the call names those attributes.

Most other operations, including [`select`](../select/select.md), [`update`](../select/update.md), [`view`](../select/view.md), [`join`](../join/join.md), and [`drop_columns`](../select/drop-columns.md), clear both attributes. Call `with_keys` or `with_unique_keys` again on the result to restore them.

## Examples

In this example, each combination of `Key1` and `Key2` values appears in exactly one row of `unique_keyed_table`, so the key columns form a true primary key and the Deephaven UI counts each selected key as one row. Printing the table's attributes shows `keyColumns` and `uniqueKeys`.

```python order=:log
from deephaven import empty_table

not_keyed = empty_table(100).update(["Key1 = i", "Key2 = i + 1", "Value = i * 2"])
unique_keyed_table = not_keyed.with_unique_keys(["Key1", "Key2"])
print(unique_keyed_table.attributes())
```

![Unique keyed row selection](../../../assets/how-to/keyed-row-selection-unique.png)

## Related documentation

- [Keyed row selection](../../../how-to-guides/keyed-row-selection.md)
- [`with_keys`](./withKeys.md)
- [`with_attributes`](./withAttributes.md)
- [`without_attributes`](./withoutAttributes.md)
- [`attributes`](../metadata/attributes.md)
- [`where`](../filter/where.md)
- [`where_in`](../filter/where-in.md)
- [`where_not_in`](../filter/where-not-in.md)
- [`where_one_of`](../filter/where-one-of.md)
- [`sort`](../sort/sort.md)
- [`sort_descending`](../sort/sort-descending.md)
- [`reverse`](../sort/reverse.md)
- [`flatten`](../select/flatten.md)
- [`update_view`](../select/update-view.md)
- [`lazy_update`](../select/lazy-update.md)
- [`natural_join`](../join/natural-join.md)
- [`exact_join`](../join/exact-join.md)
- [`aj`](../join/aj.md)
- [`raj`](../join/raj.md)
- [`select`](../select/select.md)
- [`update`](../select/update.md)
- [`view`](../select/view.md)
- [`join`](../join/join.md)
- [`drop_columns`](../select/drop-columns.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.with_unique_keys)
