---
title: time_window
---

`time_window` adds a Boolean column to a table that shows whether each row's timestamp is within a given amount of time of the current time. It is in the [`deephaven.experimental`](/core/pydoc/code/deephaven.experimental.html) module.

The value of the new column is:

- `True` when the timestamp is less than `window` nanoseconds before the current time.
- `False` when the timestamp is `window` or more nanoseconds before the current time. A timestamp exactly `window` nanoseconds before the current time is outside the window.
- Null when the timestamp is null.

When `window` is `0` or more, timestamps after the current time are inside the window. A negative `window` marks only the timestamps more than `-window` nanoseconds after the current time.

The result keeps every row of the source table. It updates when the source table updates, and also when a row's timestamp passes out of the window. The row's value in the new column changes from `True` to `False` in the next [update cycle](../../conceptual/dag.md#update-graph-cycles).

## Syntax

```python syntax
time_window(table: Table, ts_col: str, window: int, bool_col: str) -> Table
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The source table.

</Param>
<Param name="ts_col" type="str">

The name of the timestamp column in the source table. The column must hold [`Instant`](../query-language/types/date-time.md#instant) values, or `long` values that are nanoseconds since the epoch. Convert a [`ZonedDateTime`](../query-language/types/date-time.md#zoneddatetime) column to `Instant` with the built-in function [`toInstant`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#toInstant(java.time.ZonedDateTime)) first, because most `ZonedDateTime` columns cause an exception.

</Param>
<Param name="window" type="int">

The size of the window, in nanoseconds.

A `window` of `0` marks only the rows whose timestamps are after the current time. For example, apply it to an expiration time column to mark the options that have not yet expired.

</Param>
<Param name="bool_col" type="str">

The name of the new Boolean column. If the source table already has a column with this name, the new column replaces it.

</Param>
</ParamTable>

## Returns

A new table with all of the source table's rows and columns, plus the new Boolean column.

## Examples

The following example creates a [time table](../table-operations/create/timeTable.md) that adds a row every second. It then applies `time_window` to show whether each row is less than five seconds old.

```python order=null ticking-table
from deephaven.experimental import time_window
from deephaven import time_table

source = time_table("PT00:00:01")

result = time_window(source, "Timestamp", 5_000_000_000, "WithinLastFiveSeconds")
```

![The `result` table ticking. `WithinLastFiveSeconds` is true for rows from the last five seconds and false for older rows](../../assets/reference/windowcheckpy.gif)

## Related documentation

- [Deephaven's live directed acyclic graph (DAG)](../../conceptual/dag.md)
- [Filter table data](../../how-to-guides/use-filters.md)
- [Date-time type](../query-language/types/date-time.md)
- [`time_table`](../table-operations/create/timeTable.md)
- [Pydoc](/core/pydoc/code/deephaven.experimental.html#deephaven.experimental.time_window)
