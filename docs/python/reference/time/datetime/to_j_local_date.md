---
title: to_j_local_date
---

`to_j_local_date` converts a date-time value to a Java `LocalDate`, which is a date without a time or time zone.

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in functions [`parseLocalDate`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#parseLocalDate(java.lang.String)) and [`toLocalDate`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#toLocalDate(java.time.Instant,java.time.ZoneId)) instead of `to_j_local_date`. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
to_j_local_date(
    dt: LocalDate | str | datetime.date | datetime.datetime | numpy.datetime64 | pandas.Timestamp | None,
) -> LocalDate | None
```

## Parameters

<ParamTable>
<Param name="dt" type="LocalDate | str | datetime.date | datetime.datetime | numpy.datetime64 | pandas.Timestamp | None">

The date-time value to convert. If `None` or a null value such as `pandas.NaT` is provided, `None` is returned.

- A `str` uses the format `yyyy-MM-dd`. For example, `2024-10-12` is October 12, 2024.
- A [`datetime.date`](https://docs.python.org/3/library/datetime.html#datetime.date) converts directly.
- A [`datetime.datetime`](https://docs.python.org/3/library/datetime.html#datetime.datetime) or [`pandas.Timestamp`](https://pandas.pydata.org/docs/reference/api/pandas.Timestamp.html) keeps its date as written. The time and time zone are discarded.
- A [`numpy.datetime64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.datetime64) keeps its date. A value with nanosecond units raises a `TypeError`, so convert it to microseconds first with `astype("datetime64[us]")`.

</Param>
</ParamTable>

## Returns

A `LocalDate`, or `None` if the input is null. A value that cannot be parsed or converted raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). An unsupported type raises a `TypeError`.

## Examples

The following example converts the current date from [`dh_today`](./dh_today.md).

```python order=:log
from deephaven.time import dh_today, to_j_local_date

print(to_j_local_date(dh_today()))
```

The following example converts a string, a Python `date`, a Python `datetime`, a NumPy `datetime64`, and a pandas `Timestamp`.

```python order=:log
from deephaven.time import to_j_local_date
import datetime
import numpy as np
import pandas as pd

print(to_j_local_date("2024-10-12"))
print(to_j_local_date(datetime.date(2024, 9, 2)))
print(to_j_local_date(datetime.datetime(2024, 9, 3, 11, 30)))
print(to_j_local_date(np.datetime64("2024-09-04")))
print(to_j_local_date(pd.Timestamp("2024-11-11")))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [`dh_today`](./dh_today.md)
- [`to_date`](./to_date.md)
- [`to_j_local_time`](./to_j_local_time.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_j_local_date)
