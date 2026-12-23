---
title: to_j_period
---

`to_j_period` converts a time duration value to a Java [`Period`](../../query-language/types/periods.md), which is an amount of calendar time in years, months, and days. For clock time in hours, minutes, and seconds, use [`to_j_duration`](./to_j_duration.md).

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in function [`parsePeriod`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parsePeriod(java.lang.String)) instead of `to_j_period`. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
to_j_period(
    dt: Period | str | datetime.timedelta | numpy.timedelta64 | pandas.Timedelta | None,
) -> Period | None
```

## Parameters

<ParamTable>
<Param name="dt" type="Period | str | datetime.timedelta | numpy.timedelta64 | pandas.Timedelta | None">

The time duration value to convert. If `None` or a null value such as `pandas.NaT` is provided, `None` is returned.

- A `str` uses the format `[-]PnYnMnWnD`, the ISO 8601 period format. Each `n` is a whole number, which can be negative, and units that are zero can be left out. For example, `P1M` is one month, and `-P1Y2M` is negative one year and two months. Weeks convert to days, so `P1W5D` gives a period of 12 days.
- A [`datetime.timedelta`](https://docs.python.org/3/library/datetime.html#datetime.timedelta) or [`pandas.Timedelta`](https://pandas.pydata.org/docs/reference/api/pandas.Timedelta.html) must be a nonzero number of whole days. Any other value raises a `ValueError`.
- A [`numpy.timedelta64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.timedelta64) must have units of years, months, weeks, or days. Any other unit raises a `ValueError`.

</Param>
</ParamTable>

## Returns

A [`Period`](../../query-language/types/periods.md), or `None` if the input is null. A string that cannot be parsed raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). An unsupported type raises a `TypeError`.

## Examples

The following example converts a string, a Python `timedelta`, a NumPy `timedelta64`, and a pandas `Timedelta`.

```python order=:log
from deephaven.time import to_j_period
from datetime import timedelta
import numpy as np
import pandas as pd

print(to_j_period("P1W5D"))
print(to_j_period(timedelta(days=21)))
print(to_j_period(np.timedelta64(2, "Y")))
print(to_j_period(pd.Timedelta(11, "D")))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [Periods](../../query-language/types/periods.md)
- [`to_j_duration`](./to_j_duration.md)
- [`to_np_timedelta64`](./to_np_timedelta64.md)
- [`to_pd_timedelta`](./to_pd_timedelta.md)
- [`to_timedelta`](./to_timedelta.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_j_period)
