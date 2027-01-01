---
title: instantNanos
---

`instantNanos` is a method of a [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html). It returns the clock's current time as an [`Instant`](../../query-language/types/date-time.md#instant), with the finest resolution that the clock provides. If millisecond resolution is enough, use [`instantMillis`](./instantMillis.md) instead.

To get the clock that Deephaven uses, call [`currentClock`](../datetime/currentClock.md). [`now`](../datetime/now.md) does the same in one call.

## Syntax

```groovy syntax
currentClock().instantNanos()
```

## Parameters

This method takes no parameters.

## Returns

The clock's current time as an [`Instant`](../../query-language/types/date-time.md#instant). The resolution is the same as that of [`currentTimeNanos`](./currentTimeNanos.md).

## Examples

The following example gets the current clock with [`currentClock`](../datetime/currentClock.md) and prints its time as an [`Instant`](../../query-language/types/date-time.md#instant).

```groovy order=:log
println currentClock().instantNanos()
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Date-time type](../../query-language/types/date-time.md)
- [`currentClock`](../datetime/currentClock.md)
- [`currentTimeNanos`](./currentTimeNanos.md)
- [`instantMillis`](./instantMillis.md)
- [`now`](../datetime/now.md)
- [`Clock` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html)
- [`instantNanos` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html#instantNanos())
