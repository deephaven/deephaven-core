---
title: simple_date_format
---

`simple_date_format` creates a Java `SimpleDateFormat` from a date-time format pattern. The `SimpleDateFormat` parses strings in formats that Deephaven's [built-in parsing functions](../../query-language/query-library/auto-imported/index.md) do not support.

> [!NOTE]
> Call `simple_date_format` in Python code, not directly in a [query string](../../../how-to-guides/query-string-overview.md). Assign the result to a variable, and then use the variable in query strings.

> [!WARNING]
> A `SimpleDateFormat` is not thread-safe, and the engine can compute columns concurrently and split one column across threads. Create a separate `SimpleDateFormat` for each column. For large tables, use a thread-safe Java `DateTimeFormatter` instead, as shown in [Parse and format date-time columns](../../../conceptual/time-in-deephaven.md#parse-and-format-date-time-columns).

## Syntax

```python syntax
simple_date_format(pattern: str) -> SimpleDateFormat
```

## Parameters

<ParamTable>
<Param name="pattern" type="str">

The date-time format pattern. For example, `yyyy/MM/dd HH:mm:ss` matches the string `2021/12/10 14:21:17`. Use lowercase `y` for the year and lowercase `d` for the day of the month. An invalid pattern raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
</ParamTable>

## Returns

A Java `SimpleDateFormat`. If the pattern has no time zone, the `SimpleDateFormat` reads strings in the server's [default time zone](./dh_time_zone.md).

## Examples

The following example creates a `SimpleDateFormat`, and then uses it in a query string to convert a column of strings to [`Instant`](../../query-language/types/date-time.md#instant) values. The server that runs the example reads the strings in UTC, and the table displays the results in US Eastern Time, which is five hours earlier.

```python order=result,source
from deephaven import empty_table
from deephaven.time import simple_date_format

input_format = simple_date_format("yyyy/MM/dd HH:mm:ss")

source = empty_table(3).update(["DateString = `2021/12/1` + i + ` 14:21:17`"])
result = source.update(["Timestamp = input_format.parse(DateString).toInstant()"])
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`dh_time_zone`](./dh_time_zone.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.simple_date_format)
