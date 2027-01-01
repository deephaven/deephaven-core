---
title: to_j_time_zone
---

`to_j_time_zone` converts a time zone value to a [`TimeZone`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.TimeZone), which is a Java `java.time.ZoneId`.

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in function [`parseTimeZone`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseTimeZone(java.lang.String)) instead of `to_j_time_zone`. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
to_j_time_zone(
    tz: TimeZone | str | datetime.tzinfo | datetime.datetime | pandas.Timestamp | None,
) -> TimeZone | None
```

## Parameters

<ParamTable>
<Param name="tz" type="TimeZone | str | datetime.tzinfo | datetime.datetime | pandas.Timestamp | None">

The time zone value to convert. If `None` or a null value such as `pandas.NaT` is provided, `None` is returned.

- A `str` is a time zone name, such as `America/New_York`, an alias, such as `ET`, or a UTC offset, such as `+03:00`. To define an alias, use [`time_zone_alias_add`](./time_zone_alias_add.md).
- A [`datetime.tzinfo`](https://docs.python.org/3/library/datetime.html#datetime.tzinfo) is a named time zone from `zoneinfo` or `pytz`, or a fixed UTC offset in whole minutes. A fixed offset gives a time zone such as `UTC+03:00`.
- A [`datetime.datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime) or [`pandas.Timestamp`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.html) converts its time zone. A value without a time zone raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
</ParamTable>

## Returns

A [`TimeZone`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.TimeZone), or `None` if the input is null. A value that cannot be parsed or converted raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). An unsupported type raises a `TypeError`.

## Examples

The following example converts a time zone alias, a Python `timezone` with a fixed offset, and the time zone of a pandas `Timestamp`.

```python order=:log
from deephaven.time import to_j_time_zone
from datetime import timedelta, timezone
import pandas as pd

print(to_j_time_zone("ET"))
print(to_j_time_zone(timezone(timedelta(hours=3))))
print(to_j_time_zone(pd.Timestamp("2024-08-01", tz="Asia/Tokyo")))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [`dh_time_zone`](./dh_time_zone.md)
- [`time_zone_alias_add`](./time_zone_alias_add.md)
- [`time_zone_alias_rm`](./time_zone_alias_rm.md)
- [`to_j_zdt`](./to_j_zdt.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_j_time_zone)
