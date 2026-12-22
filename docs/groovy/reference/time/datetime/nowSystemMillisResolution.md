---
title: nowSystemMillisResolution
---

`nowSystemMillisResolution` returns the current [date-time](../../query-language/types/date-time.md) as an `Instant` with millisecond resolution, according to the system clock. For nanosecond resolution, use [`nowSystem`](./nowSystem.md).

This method ignores any clock set with [`setClock`](./setClock.md), so it returns the system time even during a replay simulation. To use the [current clock](./currentClock.md), which can return the replay time, use [`nowMillisResolution`](./nowMillisResolution.md).

## Syntax

```groovy syntax
nowSystemMillisResolution()
```

## Parameters

This method takes no parameters.

## Returns

The current date-time as an `Instant` with millisecond resolution, according to the system clock.

## Examples

```groovy order=:log
println nowSystemMillisResolution()
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [`currentClock`](./currentClock.md)
- [`nowMillisResolution`](./nowMillisResolution.md)
- [`nowSystem`](./nowSystem.md)
- [`setClock`](./setClock.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#nowSystemMillisResolution())
