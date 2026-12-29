---
title: dh_time_zone
---

`dh_time_zone` returns the default time zone of the Deephaven server. To change the default, see [How do I set the default time zone in Deephaven Community Core?](../../community-questions/set-timezone.md).

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in function [`timeZone`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#timeZone()) instead of `dh_time_zone`. The built-in function runs entirely in Java, so it avoids the cost of crossing between Python and Java. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
dh_time_zone() -> TimeZone
```

## Parameters

This function takes no parameters.

## Returns

The default time zone as a [`TimeZone`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.TimeZone), which is a Java `java.time.ZoneId`.

## Examples

The following example prints the default time zone.

```python order=:log
from deephaven.time import dh_time_zone

print(dh_time_zone())
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [How do I set the default time zone in Deephaven Community Core?](../../community-questions/set-timezone.md)
- [`dh_now`](./dh_now.md)
- [`dh_today`](./dh_today.md)
- [`time_zone_alias_add`](./time_zone_alias_add.md)
- [`to_j_time_zone`](./to_j_time_zone.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.dh_time_zone)
