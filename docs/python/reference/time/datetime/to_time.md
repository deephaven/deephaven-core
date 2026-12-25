---
title: to_time
---

`to_time` converts a Java `LocalTime` or [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to a Python [`datetime.time`](https://docs.python.org/3/library/datetime.html#datetime.time).

> [!WARNING]
> Avoid `to_time` in [query strings](../../../how-to-guides/query-string-overview.md). It converts a Java value to a Python value, so every call crosses the [Python-Java boundary](../../../conceptual/python-java-boundary.md), which slows the query. For more information, see [Time in Deephaven](../../../conceptual/time-in-deephaven.md).

## Syntax

```python syntax
to_time(dt: LocalTime | ZonedDateTime | None) -> datetime.time | None
```

## Parameters

<ParamTable>
<Param name="dt" type="LocalTime | ZonedDateTime | None">

The Java value to convert. If `None` is provided, `None` is returned. Any other type raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A [`datetime.time`](https://docs.python.org/3/library/datetime.html#datetime.time), or `None` if the input is `None`. For a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime), the result is the time in its own time zone. The result has microsecond resolution, so any remaining nanoseconds are dropped.

## Examples

The following example converts a `LocalTime` and a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

```python order=:log
from deephaven.time import to_j_local_time, to_j_zdt, to_time

local_time = to_j_local_time("11:11:11.23142")
zdt = to_j_zdt("2023-03-12T11:34:02 ET")

print(to_time(local_time))
print(to_time(zdt))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`to_date`](./to_date.md)
- [`to_datetime`](./to_datetime.md)
- [`to_j_local_time`](./to_j_local_time.md)
- [`to_j_zdt`](./to_j_zdt.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_time)
