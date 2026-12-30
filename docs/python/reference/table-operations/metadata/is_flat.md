---
title: is_flat
---

The `is_flat` property returns `True` if the table is guaranteed to be flat, and `False` otherwise.

A flat table's [row keys](../../../conceptual/table-update-model.md#describing-table-updates) run contiguously from 0 to the number of rows minus 1, and stay that way after every update. A `False` result does not mean the row keys have gaps. It means only that the engine does not guarantee flatness, so a table whose row keys happen to run from 0 can still return `False`.

Use [`flatten`](../select/flatten.md) to get a flat version of a table.

## Syntax

```python syntax
source.is_flat -> bool
```

## Parameters

This property takes no arguments. Access it without parentheses.

## Returns

A boolean value that is `True` if the table is guaranteed to be flat or `False` otherwise.

## Example

The following example creates a table with [`empty_table`](../create/emptyTable.md), filters it with [`where`](../filter/where.md), and flattens the filtered table with [`flatten`](../select/flatten.md). It also filters the source table to its first five rows. It then prints the value of `is_flat` for each table.

```python order=:log
from deephaven import empty_table

source = empty_table(10).update("X = i")
filtered = source.where("X % 2 == 0")
flat = filtered.flatten()
first_five = source.where("X < 5")

print(source.is_flat)
print(filtered.is_flat)
print(flat.is_flat)
print(first_five.is_flat)
```

The source table's row keys run from 0 to 9, and the flattened table's run from 0 to 4, so both print `True`. The filtered table keeps the row keys of the rows that pass the filter (0, 2, 4, 6, and 8), so it prints `False`. The `first_five` table's row keys happen to run from 0 to 4, but [`where`](../filter/where.md) does not guarantee flatness, so it also prints `False`.

## Related documentation

- [Table update model](../../../conceptual/table-update-model.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`empty_table`](../create/emptyTable.md)
- [`flatten`](../select/flatten.md)
- [`where`](../filter/where.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.is_flat)
