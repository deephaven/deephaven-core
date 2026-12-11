---
title: head_pct
---

The `head_pct` method returns a table with a specific percentage of rows from the beginning of the source table.

> [!CAUTION]
> Calling `head_pct` on a [blink table](../../../conceptual/table-types.md#specialization-3-blink) raises an error. To keep the first rows of a blink table, use [`head`](./head.md).

## Syntax

```python syntax
table.head_pct(pct: float) -> Table
```

## Parameters

<ParamTable>
<Param name="pct" type="float">

The percentage of rows to return, given as a floating-point number from 0 (0%) to 1 (100%), inclusive. A value outside this range raises an error.

</Param>
</ParamTable>

## Returns

A new table containing the first `pct` of the source table's rows, where `pct` is a fraction (`0.4` means 40%).

`head_pct` rounds the number of rows up to the nearest whole row. Because the calculation uses floating-point arithmetic, a percentage that should give a whole number of rows can return one extra row. For example, `head_pct(0.07)` on a 100-row table returns 8 rows, because `0.07 * 100` evaluates to `7.000000000000001`.

If the source table is [refreshing](../../../conceptual/table-types.md), the result updates to always contain the first `pct` of the source's current rows, recalculating the number of rows from the source's current size.

## Examples

The following example returns the first 40% and the first 25% of the rows in a seven-row table. Forty percent of seven rows is 2.8, which rounds up to three rows in `result`. Twenty-five percent of seven rows is 1.75, which rounds up to two rows in `result1`.

```python order=source,result,result1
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

result = source.head_pct(pct=0.40)
result1 = source.head_pct(pct=0.25)
```

The following example uses `head_pct` on a ticking [time table](../create/timeTable.md). As `source` ticks, `result` grows so that it always holds the first half of the rows.

```python order=null ticking-table
from deephaven import time_table

source = time_table("PT1s")

result = source.head_pct(0.5)
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [How to create time tables](../../../how-to-guides/time-table.md)
- [`head`](./head.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`slice_pct`](./slice-pct.md)
- [`string_col`](../create/stringCol.md)
- [`tail_pct`](./tail-pct.md)
- [`time_table`](../create/timeTable.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.head_pct)
