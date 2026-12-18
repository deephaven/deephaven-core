---
title: reverse
---

`reverse` reverses the order of rows in a table.

## Syntax

```groovy syntax
table.reverse()
```

## Parameters

This method takes no arguments.

## Returns

A new table with all of the rows from the input table in reverse order.

## When to use `reverse`

Use `reverse` to flip a table's existing row order, such as showing the newest rows of an [append-only table](../../../conceptual/table-types.md#specialization-1-append-only) first. `reverse` does not compare column values. To order rows by the values in one or more columns, use [`sortDescending`](./sort-descending.md) or [`sort`](./sort.md).

After `reverse` on an [append-only table](../../../conceptual/table-types.md#specialization-1-append-only), the newest row for each key comes first, so use [`firstBy`](../group-and-aggregate/firstBy.md) rather than [`lastBy`](../group-and-aggregate/lastBy.md) to get it. See [Why isn't `lastBy` updating when called on ticking data?](../../community-questions/last-by-not-ticking.md)

## Examples

The following example creates a table and then reverses the order of its rows.

```groovy order=source,result
source = newTable(
    stringCol("Tool", "Paring", "Bread", "Steak", "Butter", "Teaspoon", "Spoon", "Slotted", "Ladle"),
    stringCol("Type", "Knife", "Knife", "Knife", "Knife", "Spoon", "Spoon", "Spoon", "Spoon"),
    intCol("Quantity", 5, 8, 11, 10, 24, 3, 2, 4),
)

result = source.reverse()
```

The following example reverses a ticking table created with [`timeTable`](../create/timeTable.md), so that each new row appears at the top.

```groovy ticking-table order=null
source = timeTable("PT1S")
result = source.reverse()
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Create a time table](../../../how-to-guides/time-table.md)
- [Sort table data](../../../how-to-guides/sort.md)
- [Why isn't `lastBy` updating when called on ticking data?](../../community-questions/last-by-not-ticking.md)
- [`firstBy`](../group-and-aggregate/firstBy.md)
- [`intCol`](../create/intCol.md)
- [`lastBy`](../group-and-aggregate/lastBy.md)
- [`newTable`](../create/newTable.md)
- [`sort`](./sort.md)
- [`sortDescending`](./sort-descending.md)
- [`stringCol`](../create/stringCol.md)
- [`timeTable`](../create/timeTable.md)
- [`reverse` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#reverse())
