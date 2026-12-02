---
title: with_keys
---

The `with_keys` method returns a table that shares the underlying data and schema with the source table, but with the specified columns marked as its key columns.

Key columns are metadata that consumers such as the Deephaven UI use to identify which rows represent the same real-world entity. For example, the Deephaven UI tracks a [selection by key value](../../../how-to-guides/keyed-row-selection.md), so selecting one row selects every row that shares its key. Key columns do not affect the table's data. `with_keys` records them in the `keyColumns` [attribute](../metadata/attributes.md) (a named piece of table metadata). Multiple rows may share the same key column values. To also record that each combination of key values identifies exactly one row, use [`with_unique_keys`](./withUniqueKeys.md) instead. In addition to `keyColumns`, `with_unique_keys` sets the `uniqueKeys` attribute to `True`, but it does not verify that the keys are unique.

## Syntax

```python syntax
with_keys(cols: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The key column name(s). At least one name is required, and every name must be an existing column in the source table.

</Param>
</ParamTable>

## Returns

A table that shares the underlying data and schema with the source table, with the `keyColumns` attribute set to the specified column names joined by commas (for example, `"Key1,Key2"`). If the source table already has the same key columns in the same order, the result is backed by the source table itself.

> [!NOTE]
> `with_keys` only sets `keyColumns`. It does not clear an existing `uniqueKeys` attribute. If the source table was previously marked with [`with_unique_keys`](./withUniqueKeys.md), `uniqueKeys` remains `True` after calling `with_keys`, even though the new key columns may no longer be unique. To drop the record that the keys are unique, also remove `uniqueKeys` with [`without_attributes`](./withoutAttributes.md). For example, `table.with_keys(cols).without_attributes("uniqueKeys")` sets the key columns to `cols` and removes `uniqueKeys`.

## Preserved through table operations

The `keyColumns` and `uniqueKeys` attributes are preserved by:

- [`where`](../filter/where.md), [`where_in`](../filter/where-in.md), [`where_not_in`](../filter/where-not-in.md), and [`where_one_of`](../filter/where-one-of.md)
- [`sort`](../sort/sort.md) and [`sort_descending`](../sort/sort-descending.md)
- [`reverse`](../sort/reverse.md)
- [`flatten`](../select/flatten.md)
- [`update_view`](../select/update-view.md) (except as noted below) and [`lazy_update`](../select/lazy-update.md)
- [`natural_join`](../join/natural-join.md), [`exact_join`](../join/exact-join.md), [`aj`](../join/aj.md), and [`raj`](../join/raj.md), which keep the left table's `keyColumns` and `uniqueKeys` and ignore the right table's

An `update_view` whose arguments are all bare names of existing columns, such as `update_view(["Key1", "Value"])`, is an exception. It drops both attributes when applied directly to a table that `with_keys`, `with_unique_keys`, [`with_attributes`](./withAttributes.md), or [`without_attributes`](./withoutAttributes.md) returns. It also drops them when applied to the result of `flatten` on a keyed table whose row set is already flat. A formula that copies or renames a column, such as `update_view("KeyCopy = Key1")`, keeps them.

[`with_attributes`](./withAttributes.md) and [`without_attributes`](./withoutAttributes.md) are a separate case: they preserve every attribute that the call does not explicitly add or remove, so `keyColumns` and `uniqueKeys` survive unless the call names those attributes.

Most other operations, including [`select`](../select/select.md), [`update`](../select/update.md), [`view`](../select/view.md), [`join`](../join/join.md), and [`drop_columns`](../select/drop-columns.md), clear both attributes. Call `with_keys` or [`with_unique_keys`](./withUniqueKeys.md) again on the result to restore them.

## Examples

In this example, `Key1` and `Key2` together form the key column set for `keyed_table`. The combination of their values repeats every six rows, so selecting a row in the Deephaven UI selects every sixth row: every row that shares its combination. Printing the table's attributes shows `keyColumns`.

```python order=:log
from deephaven import empty_table

not_keyed = empty_table(100).update(["Key1 = i % 3", "Key2 = i % 2", "Value = i"])
keyed_table = not_keyed.with_keys(["Key1", "Key2"])
print(keyed_table.attributes())
```

![Keyed row selection](../../../assets/how-to/keyed-row-selection.png)

## Related documentation

- [Keyed row selection](../../../how-to-guides/keyed-row-selection.md)
- [`with_unique_keys`](./withUniqueKeys.md)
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
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.with_keys)
