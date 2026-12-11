---
title: tail
---

The `tail` method returns a table containing the last `size` rows of the source table, or all rows if the source has fewer.

## Syntax

```groovy syntax
table.tail(size)
```

## Parameters

<ParamTable>
<Param name="size" type="long">

The number of rows to return. Must be zero or greater. A negative value throws an error.

</Param>
</ParamTable>

## Returns

A new table containing the last `size` rows of the source table, or all rows if the source has fewer. When `size` is greater than zero, the result also depends on the source table:

- [Blink table](../../../conceptual/table-types.md#specialization-3-blink): the result is a [ring table](../../../conceptual/table-types.md#specialization-4-ring) that keeps the last `size` rows added across all [update cycles](../../../conceptual/table-update-model.md). This is the same result as [`RingTableTools.of`](../create/ringTable.md).
- Any other [refreshing](../../../conceptual/table-types.md) table: the result updates to hold the last `size` rows as the source changes.

## Examples

The following example creates a seven-row table and uses `tail` to return its last two rows.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "C", "F", "B", "E", "D", "A"),
    intCol("Number", NULL_INT, 2, 1, NULL_INT, 4, 5, 3),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink", "blue"),
    intCol("Code", 12, 13, 11, NULL_INT, 16, 14, NULL_INT)
)

result = source.tail(2)
```

The following example uses `tail` on a [blink table](../../../conceptual/table-types.md#specialization-3-blink). The result keeps the five most recently added rows, regardless of which [update cycle](../../../conceptual/table-update-model.md) added them.

```groovy ticking-table order=null
source = timeTableBuilder().period("PT0.5S").blinkTable(true).build()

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
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`RingTableTools.of`](../create/ringTable.md)
- [Nulls](../../query-language/types/nulls.md)
- [`slice`](./slice.md)
- [`stringCol`](../create/stringCol.md)
- [`tailBy`](../group-and-aggregate/tailBy.md)
- [`tailPct`](./tail-pct.md)
- [`timeTableBuilder`](../create/timeTable.md)
- [Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#tail(long))
