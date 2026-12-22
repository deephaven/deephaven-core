---
title: tail
---

The `tail` method returns a table containing the last `num_rows` rows of the source table, or all rows if the source has fewer.

## Syntax

```python syntax
table.tail(num_rows: int) -> Table
```

## Parameters

<ParamTable>
<Param name="num_rows" type="int">

The number of rows to return. Must be zero or greater. A negative value raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
</ParamTable>

## Returns

A new table containing the last `num_rows` rows of the source table, or all rows if the source has fewer. When `num_rows` is greater than zero, the result also depends on the source table:

- [Blink table](../../../conceptual/table-types.md#specialization-3-blink): the result is a [ring table](../../../conceptual/table-types.md#specialization-4-ring) that keeps the last `num_rows` rows added across all [update cycles](../../../conceptual/table-update-model.md). This is the same result as [`ring_table`](../create/ringTable.md) with its default `initialize=True`.
- Any other [refreshing](../../../conceptual/table-types.md) table: the result updates to hold the last `num_rows` rows as the source changes.

## Examples

The following example creates a seven-row table and uses `tail` to return its last two rows.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        int_col("Number", [NULL_INT, 2, 1, NULL_INT, 4, 5, 3]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
        int_col("Code", [12, 13, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)

result = source.tail(2)
```

The following example uses `tail` on a [blink table](../../../conceptual/table-types.md#specialization-3-blink). The result keeps the five most recently added rows, regardless of which [update cycle](../../../conceptual/table-update-model.md) added them.

```python ticking-table order=null
from deephaven import time_table

source = time_table(period="PT0.5S", blink_table=True)

result = source.tail(5)
```

![The above `source` and `result` tables](../../../assets/reference/table-operations/tail_blink.gif)

The `source` blink table shows only the rows added in the current update cycle, while `result` shows the five most recent rows from the last several cycles.

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Table update model](../../../conceptual/table-update-model.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [Create a ring table](../../../how-to-guides/ring-table.md)
- [`head`](./head.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`ring_table`](../create/ringTable.md)
- [Nulls](../../query-language/types/nulls.md)
- [`slice`](./slice.md)
- [`string_col`](../create/stringCol.md)
- [`tail_by`](../group-and-aggregate/tailBy.md)
- [`tail_pct`](./tail-pct.md)
- [`time_table`](../create/timeTable.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.tail)
