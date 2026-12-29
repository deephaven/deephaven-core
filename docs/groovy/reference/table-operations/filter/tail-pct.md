---
title: tailPct
---

The `tailPct` method returns a table with a given fraction of rows from the end of the source table.

> [!CAUTION]
> Calling `tailPct` on a [blink table](../../../conceptual/table-types.md#specialization-3-blink) throws an error. See [Unsupported operations](../../../conceptual/table-types.md#unsupported-operations). To work with a blink table's full history, first [convert it to an append-only table](../../../conceptual/table-types.md#create-an-append-only-table-from-a-blink-table). [`tail`](./tail.md) accepts blink tables.

## Syntax

```groovy syntax
table.tailPct(percent)
```

## Parameters

<ParamTable>
<Param name="percent" type="double">

The percentage of rows to return, given as a fraction from 0 (0%) to 1 (100%), inclusive. A value outside this range throws an error.

</Param>
</ParamTable>

## Returns

A new table containing the last `percent` fraction of the source table's rows, rounded up to a whole number of rows. Because Deephaven computes the product in floating point, a fraction such as `0.07` can round up to one more row than exact decimal math suggests (8 rows of a 100-row table).

For a [refreshing](../../../conceptual/table-types.md) source table, `tailPct` recomputes the number of rows as the source table's size changes.

## Examples

The following example returns the last 40% and the last 25% of the rows of a seven-row table. `tailPct` rounds the number of rows up:

- `result`: 40% of 7 rows is 2.8, which rounds up to the last three rows.
- `result1`: 25% of 7 rows is 1.75, which rounds up to the last two rows.

```groovy order=source,result,result1
source = newTable(
    stringCol("Letter", "A", "C", "F", "B", "E", "D", "A"),
    intCol("Number", NULL_INT, 2, 1, NULL_INT, 4, 5, 3),
    stringCol("Color", "red", "blue", "orange", "purple", "yellow", "pink", "blue"),
    intCol("Code", 12, 13, 11, NULL_INT, 16, 14, NULL_INT)
)

result = source.tailPct(0.40)
result1 = source.tailPct(0.25)
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to use filters](../../../how-to-guides/use-filters.md)
- [`headPct`](./head-pct.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [Nulls](../../query-language/types/nulls.md)
- [`slicePct`](./slice-pct.md)
- [`stringCol`](../create/stringCol.md)
- [`tail`](./tail.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#tailPct(double))
