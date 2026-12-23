---
title: to_pd_timestamp
---

`to_pd_timestamp` converts a Java [`Instant`](../../query-language/types/date-time.md#instant) or [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to a [`pandas.Timestamp`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.html).

> [!WARNING]
> Avoid `to_pd_timestamp` in [query strings](../../../how-to-guides/query-string-overview.md). It converts a Java value to a Python value, so every call crosses the [Python-Java boundary](../../../conceptual/python-java-boundary.md), which slows the query. For more information, see [Time in Deephaven](../../../conceptual/time-in-deephaven.md).

## Syntax

```python syntax
to_pd_timestamp(dt: Instant | ZonedDateTime | None) -> pandas.Timestamp | None
```

## Parameters

<ParamTable>
<Param name="dt" type="Instant | ZonedDateTime | None">

The Java value to convert. If `None` is provided, `None` is returned. Any other type raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A [`pandas.Timestamp`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.html), or `None` if the input is `None`. The result holds the time in UTC but has no time zone attached. To attach UTC, call [`tz_localize("UTC")`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.tz_localize.html) on the result. The time zone of a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) is not kept.

## Examples

The following example converts the current time.

```python order=:log
from deephaven.time import dh_now, to_pd_timestamp

pd_now = to_pd_timestamp(dh_now())

print(pd_now, type(pd_now))
```

The following example converts a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime). The first result has no time zone. The second has UTC attached.

```python order=:log
from deephaven.time import to_j_zdt, to_pd_timestamp

zdt = to_j_zdt("2024-11-04T12:22:04 ET")
pd_ts = to_pd_timestamp(zdt)

print(pd_ts)
print(pd_ts.tz_localize("UTC"))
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
- [`to_np_datetime64`](./to_np_datetime64.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_pd_timestamp)
