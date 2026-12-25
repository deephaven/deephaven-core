---
title: to_j_local_time
---

`to_j_local_time` converts a time value to a Java `LocalTime`, which is the time shown on a clock, without a date or time zone.

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in functions [`parseLocalTime`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseLocalTime(java.lang.String)) and [`toLocalTime`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#toLocalTime(java.time.Instant,java.time.ZoneId)) instead of `to_j_local_time`. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
to_j_local_time(
    dt: LocalTime | int | str | datetime.time | datetime.datetime | numpy.datetime64 | pandas.Timestamp | None,
) -> LocalTime | None
```

## Parameters

<ParamTable>
<Param name="dt" type="LocalTime | int | str | datetime.time | datetime.datetime | numpy.datetime64 | pandas.Timestamp | None">

The value to convert. If `None` or a null value such as `pandas.NaT` is provided, `None` is returned.

- An `int` is a number of nanoseconds since the start of the day.
- A `str` uses the format `hh:mm[:ss[.nnnnnnnnn]]`. For example, `11:33:22` is 22 seconds after 11:33 AM.
- A [`datetime.time`](https://docs.python.org/3/library/datetime.html#datetime.time) converts directly.
- A [`datetime.datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime) or [`pandas.Timestamp`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.html) keeps its time as written. The date and time zone are discarded.
- A [`numpy.datetime64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.datetime64) keeps its time. A value with units of days or longer raises a `TypeError`. A value with nanosecond units raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError), so convert it to microseconds first with `astype("datetime64[us]")`.

</Param>
</ParamTable>

## Returns

A `LocalTime`, or `None` if the input is null. A value that cannot be parsed or converted raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). An unsupported type raises a `TypeError`.

## Examples

The following example converts a string.

```python order=:log
from deephaven.time import to_j_local_time

print(to_j_local_time("11:11:11.23142"))
```

The following example converts an integer, a Python `time`, a Python `datetime`, a NumPy `datetime64`, and a pandas `Timestamp`.

```python order=:log
from deephaven.time import to_j_local_time
import datetime
import numpy as np
import pandas as pd

# 9,000 seconds after the start of the day
print(to_j_local_time(9_000_000_000_000))
print(to_j_local_time(datetime.time(11, 11, 11)))
print(to_j_local_time(datetime.datetime(2024, 11, 11, 12, 11)))
print(to_j_local_time(np.datetime64("2024-04-11T08:00")))
print(to_j_local_time(pd.Timestamp("2024-05-12T13:11")))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [`to_j_local_date`](./to_j_local_date.md)
- [`to_time`](./to_time.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_j_local_time)
