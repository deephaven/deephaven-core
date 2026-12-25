---
title: is_blink
---

The `is_blink` property returns `True` if the table is a [blink table](../../../conceptual/table-types.md#specialization-3-blink), and `False` otherwise.

A blink table contains only the rows added during the current [update cycle](../../../conceptual/table-update-model.md). `is_blink` reads the table's `BlinkTable` attribute. A table returned by [`remove_blink`](../create/remove-blink.md) still drops its rows each update cycle, but it no longer has that attribute, so `is_blink` returns `False` for it.

## Syntax

```python syntax
source.is_blink -> bool
```

## Parameters

This property takes no arguments. Access it without parentheses.

## Returns

A boolean value that is `True` if the table is a blink table or `False` if it is not.

## Example

The following example creates two [time tables](../create/timeTable.md): one with `blink_table` set to `True` and one with `blink_table` set to `False`. It then prints the `is_blink` property of each table: `True` for the first table and `False` for the second.

```python ticking-table order=:log
from deephaven import time_table

tt1 = time_table(period="PT1S", blink_table=True)

tt2 = time_table(period="PT1S", blink_table=False)

print(tt1.is_blink)
print(tt2.is_blink)
```

## Related documentation

- [Table types: Blink tables](../../../conceptual/table-types.md#specialization-3-blink)
- [Table types: Specialized semantics for blink tables](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables)
- [Table update model](../../../conceptual/table-update-model.md)
- [`time_table`](../create/timeTable.md)
- [`add_only_to_blink`](../create/add-only-to-blink.md)
- [`remove_blink`](../create/remove-blink.md)
- [`blink_to_append_only`](../create/blink-to-append-only.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.is_blink)
