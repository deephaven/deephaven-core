---
title: tail_pct
---

The `tail_pct` method returns a table with a given fraction of rows from the end of the source table.

> [!CAUTION]
> Calling `tail_pct` on a [blink table](../../../conceptual/table-types.md#specialization-3-blink) raises an error. See [Unsupported operations](../../../conceptual/table-types.md#unsupported-operations). To work with a blink table's full history, first [convert it to an append-only table](../../../conceptual/table-types.md#create-an-append-only-table-from-a-blink-table). [`tail`](./tail.md) accepts blink tables.

## Syntax

```python syntax
table.tail_pct(pct: float) -> Table
```

## Parameters

<ParamTable>
<Param name="pct" type="float">

The percentage of rows to return, given as a fraction from 0 (0%) to 1 (100%), inclusive. A value outside this range raises an error.

</Param>
</ParamTable>

## Returns

A new table containing the last `pct` fraction of the source table's rows, rounded up to a whole number of rows. Because Deephaven computes the product in floating point, a fraction such as `0.07` can round up to one more row than exact decimal math suggests (8 rows of a 100-row table).

For a [refreshing](../../../conceptual/table-types.md) source table, `tail_pct` recomputes the number of rows as the source table's size changes.

## Examples

The following example returns the last 40% and the last 25% of the rows of a seven-row table. `tail_pct` rounds the number of rows up:

- `result`: 40% of 7 rows is 2.8, which rounds up to the last three rows.
- `result1`: 25% of 7 rows is 1.75, which rounds up to the last two rows.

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
        int_col("Code", [12, 13, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)

result = source.tail_pct(pct=0.40)
result1 = source.tail_pct(pct=0.25)
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [`head_pct`](./head-pct.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [Nulls](../../query-language/types/nulls.md)
- [`slice_pct`](./slice-pct.md)
- [`string_col`](../create/stringCol.md)
- [`tail`](./tail.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.tail_pct)
