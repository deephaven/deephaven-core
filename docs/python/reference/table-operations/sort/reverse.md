---
title: reverse
---

`reverse` reverses the order of rows in a table.

## Syntax

```python syntax
table.reverse() -> Table
```

## Parameters

This method takes no arguments.

## Returns

A new table with all of the rows from the input table in reverse order.

## When to use `reverse`

Use `reverse` to flip a table's existing row order, such as showing the newest rows of an [append-only table](../../../conceptual/table-types.md#specialization-1-append-only) first. `reverse` does not compare column values. To order rows by the values in one or more columns, use [`sort_descending`](./sort-descending.md) or [`sort`](./sort.md).

After `reverse` on an [append-only table](../../../conceptual/table-types.md#specialization-1-append-only), the newest row for each key comes first, so use [`first_by`](../group-and-aggregate/firstBy.md) rather than [`last_by`](../group-and-aggregate/lastBy.md) to get it. See [Why isn't `last_by` updating when called on ticking data?](../../community-questions/last-by-not-ticking.md)

## Examples

The following example creates a table and then reverses the order of its rows.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col(
            "Tool",
            [
                "Paring",
                "Bread",
                "Steak",
                "Butter",
                "Teaspoon",
                "Spoon",
                "Slotted",
                "Ladle",
            ],
        ),
        string_col(
            "Type",
            ["Knife", "Knife", "Knife", "Knife", "Spoon", "Spoon", "Spoon", "Spoon"],
        ),
        int_col("Quantity", [5, 8, 11, 10, 24, 3, 2, 4]),
    ]
)

result = source.reverse()
```

The following example reverses a ticking table created with [`time_table`](../create/timeTable.md), so that each new row appears at the top.

```python ticking-table order=null
from deephaven import time_table

source = time_table("PT1S")
result = source.reverse()
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Create a time table](../../../how-to-guides/time-table.md)
- [Sort table data](../../../how-to-guides/sort.md)
- [Why isn't `last_by` updating when called on ticking data?](../../community-questions/last-by-not-ticking.md)
- [`first_by`](../group-and-aggregate/firstBy.md)
- [`int_col`](../create/intCol.md)
- [`last_by`](../group-and-aggregate/lastBy.md)
- [`new_table`](../create/newTable.md)
- [`sort`](./sort.md)
- [`sort_descending`](./sort-descending.md)
- [`string_col`](../create/stringCol.md)
- [`time_table`](../create/timeTable.md)
- [`reverse` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.reverse)
- [`reverse` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#reverse())
