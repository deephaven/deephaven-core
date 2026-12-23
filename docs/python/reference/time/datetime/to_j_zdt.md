---
title: to_j_zdt
---

`to_j_zdt` converts a date-time value to a Java [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime).

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in function [`parseZonedDateTime`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseZonedDateTime(java.lang.String)) instead of `to_j_zdt`. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
to_j_zdt(
    dt: ZonedDateTime | str | datetime.datetime | numpy.datetime64 | pandas.Timestamp | None,
) -> ZonedDateTime | None
```

## Parameters

<ParamTable>
<Param name="dt" type="ZonedDateTime | str | datetime.datetime | numpy.datetime64 | pandas.Timestamp | None">

The date-time value to convert. If `None` or a null value such as `pandas.NaT` is provided, `None` is returned.

- A `str` uses the format `yyyy-MM-ddThh:mm:ss[.SSSSSSSSS] TZ`. `TZ` is a time zone name or alias, such as `America/New_York` or `ET`. For example, `2022-01-01T00:00:00 ET` is midnight on January 1, 2022, in US Eastern Time. A string can also end in `Z` or a UTC offset.
- A [`datetime.datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime) or [`pandas.Timestamp`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.html) with a time zone keeps that time zone.
- A `datetime.datetime` without a time zone is read in the local time zone of the Python process. The result uses the server's [default time zone](./dh_time_zone.md).
- A [`numpy.datetime64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.datetime64), or a `pandas.Timestamp` without a time zone, is read as UTC. The result uses the server's default time zone.

A `datetime.datetime` or `pandas.Timestamp` converts through a floating-point number of seconds, so the result can differ from the input by less than a microsecond. For an exact result, pass a `numpy.datetime64`. A `pandas.Timestamp` converts to one with [`to_datetime64`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.to_datetime64.html).

</Param>
</ParamTable>

## Returns

A [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime), or `None` if the input is null. A value that cannot be parsed or converted raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). An unsupported type raises a `TypeError`.

## Examples

The following example converts a string, a Python `datetime`, a pandas `Timestamp`, and a NumPy `datetime64`. The first three results keep the time zone of the input. The last uses the server's default time zone.

```python order=:log
from deephaven.time import to_j_zdt
from datetime import datetime
from zoneinfo import ZoneInfo
import numpy as np
import pandas as pd

print(to_j_zdt("2024-08-01T12:00:00 ET"))
print(to_j_zdt(datetime(2024, 8, 1, 12, tzinfo=ZoneInfo("America/Chicago"))))
print(to_j_zdt(pd.Timestamp("2024-08-01 12:00:00", tz="Asia/Tokyo")))
print(to_j_zdt(np.datetime64("2024-08-01T12:00:00")))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`dh_time_zone`](./dh_time_zone.md)
- [`to_datetime`](./to_datetime.md)
- [`to_j_instant`](./to_j_instant.md)
- [`to_j_time_zone`](./to_j_time_zone.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_j_zdt)
