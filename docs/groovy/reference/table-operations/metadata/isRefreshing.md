---
title: isRefreshing
---

The `isRefreshing` method returns a boolean value that is `true` if the table is refreshing, or `false` if it is not.

A [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) table's rows can change as new data arrives, as in a [time table](../create/timeTable.md) or most tables derived from one. A static table never changes.

## Syntax

```groovy syntax
source.isRefreshing() -> boolean
```

## Parameters

This method takes no arguments.

## Returns

A boolean value that is `true` if the table is refreshing or `false` if it is not.

## Example

The following example creates a static table with [`newTable`](../create/newTable.md) and a refreshing table with [`timeTable`](../create/timeTable.md), then prints the result of `isRefreshing` for each. The static table returns `false` and the time table returns `true`.

```groovy ticking-table order=:log
t1 = newTable(stringCol("Symbol", "AAPL", "MSFT"))

t2 = timeTable("PT1S")

println t1.isRefreshing()
println t2.isRefreshing()
```

## Related documentation

- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`newTable`](../create/newTable.md)
- [`timeTable`](../create/timeTable.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#isRefreshing())
