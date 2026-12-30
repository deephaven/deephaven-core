---
title: to_datetime
---

`to_datetime` converts a Java [`Instant`](../../query-language/types/date-time.md#instant) or [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to a Python [`datetime.datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime).

> [!WARNING]
> Avoid `to_datetime` in [query strings](../../../how-to-guides/query-string-overview.md). It converts a Java value to a Python value, so every call crosses the [Python-Java boundary](../../../conceptual/python-java-boundary.md), which slows the query. For more information, see [Time in Deephaven](../../../conceptual/time-in-deephaven.md).

## Syntax

```python syntax
to_datetime(dt: Instant | ZonedDateTime | None) -> datetime.datetime | None
```

## Parameters

<ParamTable>
<Param name="dt" type="Instant | ZonedDateTime | None">

The Java value to convert. If `None` is provided, `None` is returned. Any other type raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A [`datetime.datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime), or `None` if the input is `None`. The result has no time zone. It holds the time in the local time zone of the Python process, even if a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) has a different time zone. The result is rounded to microseconds. On Windows with Python older than 3.15, a time before 1970 raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

## Examples

The following example converts an [`Instant`](../../query-language/types/date-time.md#instant) and a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime). The Python process that runs the example uses UTC, so the second result is four hours later than the time in the string.

```python order=:log
from deephaven.time import dh_now, to_datetime, to_j_zdt

instant = dh_now()
zdt = to_j_zdt("2024-03-22T11:11:11.23142 ET")

print(to_datetime(instant))
print(to_datetime(zdt))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`dh_now`](./dh_now.md)
- [`to_date`](./to_date.md)
- [`to_j_instant`](./to_j_instant.md)
- [`to_j_zdt`](./to_j_zdt.md)
- [`to_np_datetime64`](./to_np_datetime64.md)
- [`to_pd_timestamp`](./to_pd_timestamp.md)
- [`to_time`](./to_time.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_datetime)
