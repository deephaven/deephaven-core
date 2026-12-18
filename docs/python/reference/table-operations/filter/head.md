---
title: head
---

The `head` method returns a table with a specified number of rows from the beginning of the source table.

## Syntax

```python syntax
table.head(num_rows: int) -> Table
```

## Parameters

<ParamTable>
<Param name="num_rows" type="int">

The number of rows to return. A value of `0` returns an empty table, and a negative value raises a `DHError`.

</Param>
</ParamTable>

## Returns

A new table containing the first `num_rows` rows of the source table, or all of its rows if it has fewer. How the result changes depends on the source:

- **Static source:** the result does not change.
- **[Refreshing](../../../conceptual/table-types.md) source (other than a blink table):** the result updates so that it always contains the source's current first `num_rows` rows.
- **[Blink](../../../conceptual/table-types.md#specialization-3-blink) source:** the result is an [append-only](../../../conceptual/table-types.md#specialization-1-append-only) table. It starts with the rows the source holds when `head` is called, adds rows from later updates until it holds `num_rows` rows, and then stops changing. Calling `head` again on the same blink table with the same `num_rows` returns the existing result while it is still in use, so its rows come from the first call.

## Examples

The following example returns the first two rows of the `source` table.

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
        int_col("Code", [12, 14, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)

result = source.head(2)
```

The following example uses `head` on a [blink](../../../conceptual/table-types.md#specialization-3-blink) table. The result keeps the first five rows that `source` adds and then stops changing, while `source` keeps ticking.

```python order=null ticking-table
from deephaven import time_table

source = time_table(period="PT0.10S", blink_table=True)

result = source.head(5)
```

![The above `source` and `result` tables](../../../assets/reference/table-operations/head_blink.gif)

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [How to create time tables](../../../how-to-guides/time-table.md)
- [`head_pct`](./head-pct.md)
- [`new_table`](../create/newTable.md)
- [`slice`](./slice.md)
- [`tail`](./tail.md)
- [`time_table`](../create/timeTable.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.head)
