---
title: to_np_datetime64
---

`to_np_datetime64` converts a Java [`Instant`](../../query-language/types/date-time.md#instant) or [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to a [`numpy.datetime64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.datetime64).

> [!WARNING]
> Avoid `to_np_datetime64` in [query strings](../../../how-to-guides/query-string-overview.md). It converts a Java value to a Python value, so every call crosses the [Python-Java boundary](../../../conceptual/python-java-boundary.md), which slows the query. For more information, see [Time in Deephaven](../../../conceptual/time-in-deephaven.md).

## Syntax

```python syntax
to_np_datetime64(dt: Instant | ZonedDateTime | None) -> numpy.datetime64 | None
```

## Parameters

<ParamTable>
<Param name="dt" type="Instant | ZonedDateTime | None">

The Java value to convert. If `None` is provided, `None` is returned. Any other type raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A [`numpy.datetime64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.datetime64) with nanosecond units, or `None` if the input is `None`. The result is in UTC. The time zone of a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is not kept.

## Examples

The following example converts the current time.

```python order=:log
from deephaven.time import dh_now, to_np_datetime64

np_now = to_np_datetime64(dh_now())

print(np_now, type(np_now))
```

The following example converts a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime). Midnight US Eastern Time becomes 4 AM UTC.

```python order=:log
from deephaven.time import to_j_zdt, to_np_datetime64

zdt = to_j_zdt("2024-05-22T00:00:00 ET")

print(to_np_datetime64(zdt))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`dh_now`](./dh_now.md)
- [`to_datetime`](./to_datetime.md)
- [`to_j_instant`](./to_j_instant.md)
- [`to_j_zdt`](./to_j_zdt.md)
- [`to_pd_timestamp`](./to_pd_timestamp.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_np_datetime64)
