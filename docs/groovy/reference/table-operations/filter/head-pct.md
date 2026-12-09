---
title: headPct
---

The `headPct` method returns a table with a specific percentage of rows from the beginning of the source table.

> [!CAUTION]
> Calling `headPct` on a [blink table](../../../conceptual/table-types.md#specialization-3-blink) throws an exception. To keep the first rows of a blink table, use [`head`](./head.md).

## Syntax

```groovy syntax
table.headPct(percent)
```

## Parameters

<ParamTable>
<Param name="percent" type="double">

The percentage of rows to return, given as a floating-point number from 0 (0%) to 1 (100%), inclusive. A value outside this range throws an exception.

</Param>
</ParamTable>

## Returns

A new table containing the first `percent` of the source table's rows, where `percent` is a fraction (`0.4` means 40%).

`headPct` rounds the number of rows up to the nearest whole row. Because the calculation uses floating-point arithmetic, a percentage that should give a whole number of rows can return one extra row. For example, `headPct(0.07)` on a 100-row table returns 8 rows, because `0.07d * 100` evaluates to `7.000000000000001`.

If the source table is [refreshing](../../../conceptual/table-types.md), the result updates to always contain the first `percent` of the source's current rows, recalculating the number of rows from the source's current size.

## Examples

The following example returns the first 40% and the first 25% of the rows in a seven-row table. Forty percent of seven rows is 2.8, which rounds up to three rows in `result`. Twenty-five percent of seven rows is 1.75, which rounds up to two rows in `result1`.

```groovy order=source,result,result1
source = newTable(
    stringCol("Letter", "A", "C", "F", "B", "E", "D", "A"),
    intCol("Number", NULL_INT, 2, 1, NULL_INT, 4, 5, 3),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink", "blue"),
    intCol("Code", 12, 14, 11, NULL_INT, 16, 14, NULL_INT),
)

result = source.headPct(0.40)
result1 = source.headPct(0.25)
```

The following example uses `headPct` on a ticking [time table](../create/timeTable.md). As `source` ticks, `result` grows so that it always holds the first half of the rows.

```groovy order=null ticking-table
source = timeTable("PT1s")

result = source.headPct(0.5)
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [How to create time tables](../../../how-to-guides/time-table.md)
- [`head`](./head.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`slicePct`](./slice-pct.md)
- [`stringCol`](../create/stringCol.md)
- [`tailPct`](./tail-pct.md)
- [`timeTable`](../create/timeTable.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#headPct(double))
