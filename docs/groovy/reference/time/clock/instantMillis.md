---
title: instantMillis
---

`instantMillis` is a method of a [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html). It returns the clock's current time as an [`Instant`](../../query-language/types/date-time.md#instant) with millisecond or finer resolution. For the finest resolution that the clock provides, use [`instantNanos`](./instantNanos.md).

To get the clock that Deephaven uses, call [`currentClock`](../datetime/currentClock.md). [`nowMillisResolution`](../datetime/nowMillisResolution.md) does the same in one call.

## Syntax

```groovy syntax
currentClock().instantMillis()
```

## Parameters

This method takes no parameters.

## Returns

The clock's current time as an [`Instant`](../../query-language/types/date-time.md#instant). The resolution is at least as fine as that of [`currentTimeMillis`](./currentTimeMillis.md).

## Examples

The following example gets the current clock with [`currentClock`](../datetime/currentClock.md) and prints its time as an [`Instant`](../../query-language/types/date-time.md#instant) with millisecond resolution.

```groovy order=:log
println currentClock().instantMillis()
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`currentClock`](../datetime/currentClock.md)
- [`currentTimeMillis`](./currentTimeMillis.md)
- [`instantNanos`](./instantNanos.md)
- [`nowMillisResolution`](../datetime/nowMillisResolution.md)
- [`Clock` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html)
- [`instantMillis` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html#instantMillis())
