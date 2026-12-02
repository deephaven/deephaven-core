---
title: flatten
---

The `flatten` method returns a version of the source table with a flat row set. A table is flat when its row keys run contiguously from 0 to the number of rows minus 1. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does and stays flat. Each row added or removed in the middle of the table changes the row keys of every row after it.

[`is_flat`](../metadata/is_flat.md) is `True` when the engine guarantees that a table's row set stays flat. If `is_flat` is already `True` for the source table, the result is backed by the source table itself.

## Syntax

```python syntax
table.flatten() -> Table
```

## Parameters

This method takes no arguments.

## Returns

A [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) with a flat row set.

## Example

The following example filters an [empty table](../create/emptyTable.md) with [`where`](../filter/where.md). The filter keeps the rows with row keys 0, 2, 4, 6, and 8, so the filtered table's row keys are not contiguous and the table is not flat. The first `print` shows `False` for the filtered table, and the second shows `True` for the result of `flatten`. The `RowKey` column in `source_keys` and `result_keys` is added with [`update_view`](./update-view.md) and uses the [`k`](../../query-language/variables/special-variables.md) special variable to show each row's key: 0, 2, 4, 6, and 8 before flattening, and 0 through 4 after.

```python order=:log,source_keys,result_keys
from deephaven import empty_table

source = empty_table(10).update("X = i").where("X % 2 == 0")

print(source.is_flat)

result = source.flatten()

print(result.is_flat)

source_keys = source.update_view("RowKey = k")
result_keys = result.update_view("RowKey = k")
```

## Related documentation

- [`empty_table`](../create/emptyTable.md)
- [`is_flat`](../metadata/is_flat.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`update_view`](./update-view.md)
- [`where`](../filter/where.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.flatten)
