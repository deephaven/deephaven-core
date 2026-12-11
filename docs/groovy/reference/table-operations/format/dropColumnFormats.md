---
title: dropColumnFormats
---

The `dropColumnFormats` method removes the formatting that [`formatColumns`](./format-columns.md), [`formatColumnWhere`](./format-column-where.md), and [`formatRowWhere`](./format-row-where.md) apply. That formatting can be a color, number, or date format on a column, or a color on a row.

Formatting stays on a table through operations that keep all of its columns, such as [`where`](../filter/where.md) and [`sort`](../sort/sort.md). Use `dropColumnFormats` to get the same data without that formatting.

## Syntax

```groovy syntax
table.dropColumnFormats()
```

## Parameters

This method takes no parameters.

## Returns

A table without the source table's column and row formatting. If the source table has no such formatting, the method returns the source table itself.

## Examples

The following example colors the cells in column `Y` where `X > 3` with [`formatColumnWhere`](./format-column-where.md), colors the rows where `Y < 5` with [`formatRowWhere`](./format-row-where.md), and shows column `X` with two decimal places, using the decimal format pattern `0.00` with [`formatColumns`](./format-columns.md). It then removes all of that formatting.

```groovy order=result,source
source = newTable(
    doubleCol("X", 1.5, 2.25, 3.0, 4.75, 5.5),
    intCol("Y", 6, 7, 8, 9, 3)
).formatColumnWhere("Y", "X > 3", "RED")
    .formatRowWhere("Y < 5", "BLUE")
    .formatColumns("X = Decimal(`0.00`)")

result = source.dropColumnFormats()
```

In `source`, column `X` shows two decimal places, and the matching cells and row are colored. In `result`, the data is the same, but column `X` uses the default number format and nothing is colored.

## Related documentation

- [Apply color formatting to columns](../../../how-to-guides/format-columns.md)
- [Select and create columns](../../../how-to-guides/use-select-view-update.md)
- [`doubleCol`](../create/doubleCol.md)
- [`formatColumns`](./format-columns.md)
- [`formatColumnWhere`](./format-column-where.md)
- [`formatRowWhere`](./format-row-where.md)
- [`intCol`](../create/intCol.md)
- [Named colors](./named-colors.md)
- [`newTable`](../create/newTable.md)
- [`sort`](../sort/sort.md)
- [`where`](../filter/where.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#dropColumnFormats())
