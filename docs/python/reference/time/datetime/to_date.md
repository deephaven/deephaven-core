---
title: to_date
---

`to_date` converts a Java `LocalDate` or [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) to a Python [`datetime.date`](https://docs.python.org/3/library/datetime.html#datetime.date).

> [!WARNING]
> Avoid `to_date` in [query strings](../../../how-to-guides/query-string-overview.md). It converts a Java value to a Python value, so every call crosses the [Python-Java boundary](../../../conceptual/python-java-boundary.md), which slows the query. For more information, see [Time in Deephaven](../../../conceptual/time-in-deephaven.md).

## Syntax

```python syntax
to_date(dt: LocalDate | ZonedDateTime | None) -> datetime.date | None
```

## Parameters

<ParamTable>
<Param name="dt" type="LocalDate | ZonedDateTime | None">

The Java value to convert. If `None` is provided, `None` is returned. Any other type raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A [`datetime.date`](https://docs.python.org/3/library/datetime.html#datetime.date), or `None` if the input is `None`. For a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime), the result is the date in its own time zone.

## Examples

The following example converts a `LocalDate` and a [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

```python order=:log
from deephaven.time import to_date, to_j_local_date, to_j_zdt

local_date = to_j_local_date("2024-08-01")
zdt = to_j_zdt("2024-08-02T12:00:00 ET")

print(to_date(local_date))
print(to_date(zdt))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`to_datetime`](./to_datetime.md)
- [`to_j_local_date`](./to_j_local_date.md)
- [`to_j_zdt`](./to_j_zdt.md)
- [`to_time`](./to_time.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_date)
