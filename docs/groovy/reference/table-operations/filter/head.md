---
title: head
---

The `head` method returns a table with a specified number of rows from the beginning of the source table.

## Syntax

```groovy syntax
table.head(size)
```

## Parameters

<ParamTable>
<Param name="size" type="long">

The number of rows to return. A value of `0` returns an empty table, and a negative value throws an exception.

</Param>
</ParamTable>

## Returns

A new table containing the first `size` rows of the source table, or all of its rows if it has fewer. How the result changes depends on the source:

- **Static source:** the result does not change.
- **[Refreshing](../../../conceptual/table-types.md) source (other than a blink table):** the result updates so that it always contains the source's current first `size` rows.
- **[Blink](../../../conceptual/table-types.md#specialization-3-blink) source:** the result is an [append-only](../../../conceptual/table-types.md#specialization-1-append-only) table. It starts with the rows the source holds when `head` is called, adds rows from later updates until it holds `size` rows, and then stops changing. Calling `head` again on the same blink table with the same `size` returns the existing result while it is still in use, so its rows come from the first call.

## Examples

The following example returns the first two rows of the `source` table.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "C", "F", "B", "E", "D", "A"),
    intCol("Number", NULL_INT, 2, 1, NULL_INT, 4, 5, 3),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink", "blue"),
    intCol("Code", 12, 14, 11, NULL_INT, 16, 14, NULL_INT),
)

result = source.head(2)
```

The following example uses `head` on a [blink](../../../conceptual/table-types.md#specialization-3-blink) table. The result keeps the first five rows that `source` adds and then stops changing, while `source` keeps ticking.

```groovy order=null ticking-table
source = timeTableBuilder().period("PT0.10S").blinkTable(true).build()

result = source.head(5)
```

![The above `source` and `result` tables](../../../assets/reference/table-operations/head_blink.gif)

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [How to create time tables](../../../how-to-guides/time-table.md)
- [`headPct`](./head-pct.md)
- [`newTable`](../create/newTable.md)
- [`slice`](./slice.md)
- [`tail`](./tail.md)
- [`timeTable`](../create/timeTable.md)
- [Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#head(long))
