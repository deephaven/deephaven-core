---
title: to_pd_timedelta
---

`to_pd_timedelta` converts a Java [`Duration`](../../query-language/types/durations.md) or [`Period`](../../query-language/types/periods.md) to a [`pandas.Timedelta`](https://pandas.pydata.org/docs/reference/api/pandas.Timedelta.html).

> [!WARNING]
> Avoid `to_pd_timedelta` in [query strings](../../../how-to-guides/query-string-overview.md). It converts a Java value to a Python value, so every call crosses the [Python-Java boundary](../../../conceptual/python-java-boundary.md), which slows the query. For more information, see [Time in Deephaven](../../../conceptual/time-in-deephaven.md).

## Syntax

```python syntax
to_pd_timedelta(dt: Duration | Period | None) -> pandas.Timedelta | None
```

## Parameters

<ParamTable>
<Param name="dt" type="Duration | Period | None">

The Java value to convert. If `None` is provided, `None` is returned. A [`Period`](../../query-language/types/periods.md) can contain only weeks and days. One with years or months raises a `ValueError`. Any other type raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A [`pandas.Timedelta`](https://pandas.pydata.org/docs/reference/api/pandas.Timedelta.html), or `None` if the input is `None`.

## Examples

The following example converts a [`Duration`](../../query-language/types/durations.md) and a [`Period`](../../query-language/types/periods.md).

```python order=:log
from deephaven.time import to_j_duration, to_j_period, to_pd_timedelta

duration = to_j_duration("PT42M")
period = to_j_period("P3D")

print(to_pd_timedelta(duration))
print(to_pd_timedelta(period))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Durations](../../query-language/types/durations.md)
- [Periods](../../query-language/types/periods.md)
- [`to_j_duration`](./to_j_duration.md)
- [`to_j_period`](./to_j_period.md)
- [`to_np_timedelta64`](./to_np_timedelta64.md)
- [`to_timedelta`](./to_timedelta.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.to_pd_timedelta)
