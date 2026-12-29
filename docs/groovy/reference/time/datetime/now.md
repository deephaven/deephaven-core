---
title: now
---

`now` returns the current [date-time](../../query-language/types/date-time.md) as an `Instant` with nanosecond resolution, according to the [current clock](./currentClock.md). For millisecond resolution, use [`nowMillisResolution`](./nowMillisResolution.md).

The current clock is the system clock unless [`setClock`](./setClock.md) has set a different one, such as a simulated clock. [Replaying historical data](../../../how-to-guides/replay-data.md) does not change the current clock. To always use the system clock, use [`nowSystem`](./nowSystem.md).

## Syntax

```groovy syntax
now()
```

## Parameters

This method takes no parameters.

## Returns

The current date-time as an `Instant` with nanosecond resolution, according to the [current clock](./currentClock.md).

## Examples

```groovy order=:log
println now()
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Replay data from static tables](../../../how-to-guides/replay-data.md)
- [`currentClock`](./currentClock.md)
- [`nowMillisResolution`](./nowMillisResolution.md)
- [`nowSystem`](./nowSystem.md)
- [`setClock`](./setClock.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#now())
