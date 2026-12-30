---
title: addTimeWindow
---

`addTimeWindow` adds a Boolean column to a table that shows whether each row's timestamp is within a given amount of time of the current time.

The value of the new column is:

- `true` when the timestamp is less than `windowNanos` nanoseconds before the current time.
- `false` when the timestamp is `windowNanos` or more nanoseconds before the current time. A timestamp exactly `windowNanos` nanoseconds before the current time is outside the window.
- null when the timestamp is null.

When `windowNanos` is `0` or more, timestamps after the current time are inside the window. A negative `windowNanos` marks only the timestamps more than `-windowNanos` nanoseconds after the current time.

The result keeps every row of the source table. It updates when the source table updates, and also when a row's timestamp passes out of the window. The row's value in the new column changes from `true` to `false` in the next [update cycle](../../conceptual/dag.md#update-graph-cycles).

## Syntax

```groovy syntax
WindowCheck.addTimeWindow(table, timestampColumn, windowNanos, inWindowColumn)
```

## Parameters

<ParamTable>
<Param name="table" type="QueryTable">

The source table.

</Param>
<Param name="timestampColumn" type="String">

The name of the timestamp column in the source table. The column must hold `Instant` values, or `long` values that are nanoseconds since the epoch. Convert a `ZonedDateTime` column to `Instant` with [`toInstant`](./datetime/toInstant.md) first, because most `ZonedDateTime` columns cause an exception.

</Param>
<Param name="windowNanos" type="long">

The size of the window, in nanoseconds.

A `windowNanos` of `0` marks only the rows whose timestamps are after the current time. For example, apply it to an expiration time column to mark the options that have not yet expired.

</Param>
<Param name="inWindowColumn" type="String">

The name of the new Boolean column.

</Param>
</ParamTable>

## Returns

A new table with all of the source table's rows and columns, plus the new Boolean column.

## Examples

The following example creates a [time table](../table-operations/create/timeTable.md) that adds a row every second. It then applies `addTimeWindow` to show whether each row is less than 10 seconds old.

```groovy order=null ticking-table
import io.deephaven.engine.util.WindowCheck

source = timeTable("PT00:00:01")

result = WindowCheck.addTimeWindow(source, "Timestamp", SECOND * 10, "WithinLast10Seconds")
```

![The `result` table ticking. `WithinLast10Seconds` is true for rows from the last 10 seconds and false for older rows](../../assets/reference/WindowCheck.gif)

## Related documentation

- [Deephaven's live directed acyclic graph (DAG)](../../conceptual/dag.md)
- [How to use filters](../../how-to-guides/filters.md)
- [`timeTable`](../table-operations/create/timeTable.md)
- [`toInstant`](./datetime/toInstant.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/util/WindowCheck.html)
