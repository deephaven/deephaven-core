---
title: currentClock
---

`currentClock` returns the [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html) that Deephaven uses to compute the current time. This is the system clock unless [`setClock`](./setClock.md) has set a different one, such as a simulated clock.

Methods such as [`now`](./now.md) and [`today`](./today.md) read this clock.

## Syntax

```groovy syntax
currentClock()
```

## Parameters

This method takes no parameters.

## Returns

The [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html) most recently set with [`setClock`](./setClock.md), or the system clock if no other clock is set.

## Examples

The following example gets the current clock and prints its time, first as a number of milliseconds and then as an [`Instant`](../../query-language/types/date-time.md#instant).

```groovy order=:log
println currentClock().currentTimeMillis()
println currentClock().instantNanos()
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`setClock`](./setClock.md)
- [`now`](./now.md)
- [`today`](./today.md)
- [`currentTimeMillis`](../clock/currentTimeMillis.md)
- [`currentTimeMicros`](../clock/currentTimeMicros.md)
- [`currentTimeNanos`](../clock/currentTimeNanos.md)
- [`instantMillis`](../clock/instantMillis.md)
- [`instantNanos`](../clock/instantNanos.md)
- [`Clock` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html)
- [`currentClock` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#currentClock())
