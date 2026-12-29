---
title: nowMillisResolution
---

`nowMillisResolution` returns the current [date-time](../../query-language/types/date-time.md) as an `Instant` with millisecond resolution, according to the [current clock](./currentClock.md). For nanosecond resolution, use [`now`](./now.md).

The current clock is the system clock unless [`setClock`](./setClock.md) has set a different one, such as a simulated clock. [Replaying historical data](../../../how-to-guides/replay-data.md) does not change the current clock. To always use the system clock, use [`nowSystemMillisResolution`](./nowSystemMillisResolution.md).

## Syntax

```groovy syntax
nowMillisResolution()
```

## Parameters

This method takes no parameters.

## Returns

The current date-time as an `Instant` with millisecond resolution, according to the [current clock](./currentClock.md).

## Examples

```groovy order=:log
println nowMillisResolution()
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Replay data from static tables](../../../how-to-guides/replay-data.md)
- [`currentClock`](./currentClock.md)
- [`now`](./now.md)
- [`nowSystemMillisResolution`](./nowSystemMillisResolution.md)
- [`setClock`](./setClock.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#nowMillisResolution())
