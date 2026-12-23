---
title: to_j_instant
---

`to_j_instant` converts a date-time value to a Java [`Instant`](../../query-language/types/date-time.md#instant).

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in function [`parseInstant`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseInstant(java.lang.String)) instead of `to_j_instant`. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
to_j_instant(
    dt: Instant | int | str | datetime.datetime | numpy.datetime64 | pandas.Timestamp | None,
) -> Instant | None
```

## Parameters

<ParamTable>
<Param name="dt" type="Instant | int | str | datetime.datetime | numpy.datetime64 | pandas.Timestamp | None">

The date-time value to convert. If `None` or a null value such as `pandas.NaT` is provided, `None` is returned.

- An `int` is a number of nanoseconds since the epoch.
- A `str` uses the format `yyyy-MM-ddThh:mm:ss[.SSSSSSSSS] TZ`. `TZ` is a time zone name or alias, such as `America/New_York` or `ET`. For example, `2022-01-01T00:00:00 ET` is midnight on January 1, 2022, in US Eastern Time. A string can also end in `Z` or a UTC offset, or hold an integer number of seconds, milliseconds, microseconds, or nanoseconds since the epoch. The size of the integer determines the unit.
- A [`datetime.datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime) without a time zone is read in the local time zone of the Python process.
- A [`numpy.datetime64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.datetime64) is read as UTC.
- A [`pandas.Timestamp`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.html) without a time zone is read as UTC.

A `datetime.datetime` or `pandas.Timestamp` converts through a floating-point number of seconds, so the result can differ from the input by less than a microsecond. For an exact result, pass a `numpy.datetime64` or an `int`. A `pandas.Timestamp` converts to one with [`to_datetime64`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.to_datetime64.html).

</Param>
</ParamTable>

## Returns

An [`Instant`](../../query-language/types/date-time.md#instant), or `None` if the input is null. A value that cannot be parsed or converted raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). An unsupported type raises a `TypeError`.

## Examples

The following example converts an integer, a Python `datetime`, a NumPy `datetime64`, a pandas `Timestamp`, and a string.

```python order=:log
from deephaven.time import to_j_instant
from datetime import datetime
import numpy as np
import pandas as pd

# 5 seconds after the epoch
print(to_j_instant(5_000_000_000))
print(to_j_instant(datetime(2024, 11, 2)))
print(to_j_instant(np.datetime64("2024-11-02T08:30")))
print(to_j_instant(pd.Timestamp("2024-03-01")))
print(to_j_instant("2022-01-01T00:00:00 ET"))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`to_datetime`](./to_datetime.md)
- [`to_j_zdt`](./to_j_zdt.md)
- [`to_np_datetime64`](./to_np_datetime64.md)
- [`to_pd_timestamp`](./to_pd_timestamp.md)
- [`parseInstant` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseInstant(java.lang.String))
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_j_instant)
