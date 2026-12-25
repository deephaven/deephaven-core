---
title: nowSystem
---

`nowSystem` returns the current [date-time](../../query-language/types/date-time.md) as an `Instant` with nanosecond resolution, according to the system clock. For millisecond resolution, use [`nowSystemMillisResolution`](./nowSystemMillisResolution.md).

This method ignores any clock set with [`setClock`](./setClock.md), so it returns the system time even during a replay simulation. To use the [current clock](./currentClock.md), which can return the replay time, use [`now`](./now.md).

## Syntax

```groovy syntax
nowSystem()
```

## Parameters

This method takes no parameters.

## Returns

The current date-time as an `Instant` with nanosecond resolution, according to the system clock.

## Examples

```groovy order=:log
println nowSystem()
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [`currentClock`](./currentClock.md)
- [`now`](./now.md)
- [`nowSystemMillisResolution`](./nowSystemMillisResolution.md)
- [`setClock`](./setClock.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#nowSystem())
