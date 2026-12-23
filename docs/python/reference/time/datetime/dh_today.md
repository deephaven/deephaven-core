---
title: dh_today
---

`dh_today` returns the current date as a string, according to the [Deephaven clock](../../../conceptual/time-in-deephaven.md#current-time-and-the-deephaven-clock). The Deephaven clock is the system clock unless a custom clock, such as a simulated clock, has replaced it.

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in function [`today`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#today()) instead of `dh_today`. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
dh_today(tz: TimeZone | None = None) -> str
```

## Parameters

<ParamTable>
<Param name="tz" type="TimeZone | None" optional>

The time zone that determines the date. Create one with [`to_j_time_zone`](./to_j_time_zone.md). A string is not accepted. The default is `None`, which uses the server's [default time zone](./dh_time_zone.md).

</Param>
</ParamTable>

## Returns

The current date as a string in the format `yyyy-MM-dd`.

## Examples

The following example prints the current date in the default time zone, and then in Tokyo.

```python order=:log
from deephaven.time import dh_today, to_j_time_zone

print(dh_today())
print(dh_today(to_j_time_zone("Asia/Tokyo")))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [`dh_now`](./dh_now.md)
- [`dh_time_zone`](./dh_time_zone.md)
- [`to_j_time_zone`](./to_j_time_zone.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.dh_today)
