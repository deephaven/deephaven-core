---
title: to_np_timedelta64
---

`to_np_timedelta64` converts a Java [`Duration`](../../query-language/types/durations.md) or [`Period`](../../query-language/types/periods.md) to a [`numpy.timedelta64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.timedelta64).

> [!WARNING]
> Avoid `to_np_timedelta64` in [query strings](../../../how-to-guides/query-string-overview.md). It converts a Java value to a Python value, so every call crosses the [Python-Java boundary](../../../conceptual/python-java-boundary.md), which slows the query. For more information, see [Time in Deephaven](../../../conceptual/time-in-deephaven.md).

## Syntax

```python syntax
to_np_timedelta64(dt: Duration | Period | None) -> numpy.timedelta64 | None
```

## Parameters

<ParamTable>
<Param name="dt" type="Duration | Period | None">

The Java value to convert. If `None` is provided, `None` is returned. A [`Period`](../../query-language/types/periods.md) can contain years, months, or days, but only one of them. A `Period` that combines them, such as `P1Y2M`, raises a `ValueError`. Any other type raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A [`numpy.timedelta64`](https://numpy.org/doc/stable/reference/arrays.scalars.html#numpy.timedelta64), or `None` if the input is `None`. A [`Duration`](../../query-language/types/durations.md) gives a result in nanoseconds. A [`Period`](../../query-language/types/periods.md) gives a result in years, months, or days.

## Examples

The following example converts a [`Duration`](../../query-language/types/durations.md). The result is in nanoseconds.

```python order=:log
from deephaven.time import to_j_duration, to_np_timedelta64

duration = to_j_duration("PT42M")
np_td = to_np_timedelta64(duration)

print(np_td, type(np_td))
```

The following example converts a [`Period`](../../query-language/types/periods.md) of two years. The result is in years.

```python order=:log
from deephaven.time import to_j_period, to_np_timedelta64

period = to_j_period("P2Y")

print(to_np_timedelta64(period))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Durations](../../query-language/types/durations.md)
- [Periods](../../query-language/types/periods.md)
- [`to_j_duration`](./to_j_duration.md)
- [`to_j_period`](./to_j_period.md)
- [`to_pd_timedelta`](./to_pd_timedelta.md)
- [`to_timedelta`](./to_timedelta.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_np_timedelta64)
