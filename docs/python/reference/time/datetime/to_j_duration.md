---
title: to_j_duration
---

`to_j_duration` converts a time duration value to a Java [`Duration`](../../query-language/types/durations.md), which is an amount of clock time in 24-hour days, hours, minutes, seconds, and nanoseconds. For calendar time in years, months, and days, use [`to_j_period`](./to_j_period.md).

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in function [`parseDuration`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseDuration(java.lang.String)) instead of `to_j_duration`. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
to_j_duration(
    dt: Duration | int | str | datetime.timedelta | numpy.timedelta64 | pandas.Timedelta | None,
) -> Duration | None
```

## Parameters

<ParamTable>
<Param name="dt" type="Duration | int | str | datetime.timedelta | numpy.timedelta64 | pandas.Timedelta | None">

The time duration value to convert. If `None` or a null value such as `pandas.NaT` is provided, `None` is returned.

- An `int` is a number of nanoseconds.
- A `str` uses one of two formats:
  - `[-]PnDTnHnMn.nS`, the ISO 8601 duration format. Each `n` is a whole number, except that seconds can have a fraction. Any `n` can be negative, and units that are zero can be left out. For example, `PT1H` is one hour, `P2DT3H4M` is 2 days, 3 hours, and 4 minutes, and `-PT1M5.5S` is negative 1 minute and 5.5 seconds.
  - `[-]PThh:mm:ss[.nnnnnnnnn]`. For example, `PT01:02:03` is 1 hour, 2 minutes, and 3 seconds.
- A [`pandas.Timedelta`](https://pandas.pydata.org/docs/reference/api/pandas.Timedelta.html) converts exactly.
- A [`datetime.timedelta`](https://docs.python.org/3/library/datetime.html#datetime.timedelta) longer than about 830 days can differ by some nanoseconds. For an exact result, pass a `pandas.Timedelta` or an `int`.
- A [`numpy.timedelta64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.timedelta64) in years or months converts with the average length of a year (365.2425 days) or month (one twelfth of that).

</Param>
</ParamTable>

## Returns

A [`Duration`](../../query-language/types/durations.md), or `None` if the input is null. A value that cannot be parsed or converted raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). An unsupported type raises a `TypeError`.

## Examples

The following example converts a string, an integer, a Python `timedelta`, a NumPy `timedelta64`, and a pandas `Timedelta`.

```python order=:log
from deephaven.time import to_j_duration
from datetime import timedelta
import numpy as np
import pandas as pd

print(to_j_duration("PT1H5M"))
# 500 seconds
print(to_j_duration(500_000_000_000))
print(to_j_duration(timedelta(days=40, seconds=33, microseconds=21)))
print(to_j_duration(np.timedelta64(90, "m")))
print(to_j_duration(pd.Timedelta(1, "D")))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [Durations](../../query-language/types/durations.md)
- [`to_j_period`](./to_j_period.md)
- [`to_np_timedelta64`](./to_np_timedelta64.md)
- [`to_pd_timedelta`](./to_pd_timedelta.md)
- [`to_timedelta`](./to_timedelta.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_j_duration)
