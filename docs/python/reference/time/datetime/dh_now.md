---
title: dh_now
---

`dh_now` returns the current time as an [`Instant`](../../query-language/types/date-time.md#instant), according to the [Deephaven clock](../../../conceptual/time-in-deephaven.md#current-time-and-the-deephaven-clock).

> [!IMPORTANT]
> In [query strings](../../../how-to-guides/query-string-overview.md), use the built-in function [`now`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#now()) instead of `dh_now`. The built-in function runs entirely in Java, so it avoids the cost of crossing between Python and Java. For more information, see:
>
> - [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
> - [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
> - [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)

## Syntax

```python syntax
dh_now(
    system: bool = False,
    resolution: Literal["ns", "ms"] = "ns",
) -> Instant
```

## Parameters

<ParamTable>
<Param name="system" type="bool" optional>

Which clock to read:

- `False` (default) reads the Deephaven clock. The Deephaven clock is the system clock unless a custom clock, such as a simulated clock, has replaced it.
- `True` always reads the system clock.

</Param>
<Param name="resolution" type="Literal['ns', 'ms']" optional>

The resolution of the returned time:

- `"ns"` (default) returns nanosecond resolution when the clock provides it.
- `"ms"` returns millisecond resolution.

Any other value raises a `TypeError`.

</Param>
</ParamTable>

## Returns

The current time as an [`Instant`](../../query-language/types/date-time.md#instant).

## Examples

The following example prints the current time with nanosecond resolution, and then with millisecond resolution. The last call reads the system clock even if a custom clock has replaced the Deephaven clock.

```python order=:log
from deephaven.time import dh_now

print(dh_now())
print(dh_now(resolution="ms"))
print(dh_now(system=True))
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](../../query-language/query-library/auto-imported/index.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`dh_time_zone`](./dh_time_zone.md)
- [`dh_today`](./dh_today.md)
- [Pydoc](/core/pydoc/code/deephaven.time.html#deephaven.time.dh_now)
