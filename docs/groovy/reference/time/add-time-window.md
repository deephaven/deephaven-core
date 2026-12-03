---
title: addTimeWindow
---

The `addTimeWindow` method adds a Boolean column to the source table.

- The Boolean column's value is `true` when the row's timestamp is less than `windowNanos` nanoseconds before the current time.
- The value is `false` when the timestamp is `windowNanos` or more nanoseconds before the current time. A timestamp exactly `windowNanos` nanoseconds before the current time is outside the window.
- When `windowNanos` is `0` or more, timestamps after the current time are inside the window. A negative `windowNanos` marks only the timestamps more than `-windowNanos` nanoseconds after the current time.
- If the timestamp is null, the value is null.

The resulting table adds a new row whenever the source table ticks, and modifies a row's value in the `result` column (from `true` to `false`) when it passes out of the window.

## Syntax

```
result = WindowCheck.addTimeWindow(table, timestampColumn, windowNanos, inWindowColumn)
```

## Parameters

<ParamTable>
<Param name="table" type="QueryTable">

The source table.

</Param>
<Param name="timestampColumn" type="String">

The timestamp column in the source table to monitor.

</Param>
<Param name="windowNanos" type="long">

How much time, in nanoseconds, to include in the window.
Rows with a timestamp greater than the current time minus `windowNanos` are marked `true` in the new output column.
A `windowNanos` of `0` marks only the rows whose timestamps are after the current time. For example, apply it to an expiration time column to mark the options that have not yet expired.
Results are refreshed on each [`UpdateGraph`](/core/javadoc/io/deephaven/engine/updategraph/UpdateGraph.html) cycle.

</Param>
<Param name="inWindowColumn" type="String">

The name of the new Boolean column.

</Param>
</ParamTable>

## Returns

A new table that contains an in-window Boolean column.

## Examples

The following example creates a time table, and then applies `addTimeWindow` to show whether a given row is within the last 10 seconds.

```groovy order=null ticking-table
import io.deephaven.engine.util.WindowCheck

source = timeTable("PT00:00:01")

result = WindowCheck.addTimeWindow(source, "Timestamp", SECOND * 10, "WithinLast10Seconds")
```

![The above `result` table, which displays only rows that ticked within the last ten seconds](../../assets/reference/WindowCheck.gif)

## Related documentation

- [Create a time table](../table-operations/create/timeTable.md)
- [How to use filters](../../how-to-guides/filters.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/util/WindowCheck.html)
