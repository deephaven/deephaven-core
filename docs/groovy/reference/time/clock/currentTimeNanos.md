---
title: currentTimeNanos
---

`currentTimeNanos` is a method of a [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html). It returns the clock's current time as the number of nanoseconds since the Unix epoch, `1970-01-01T00:00:00Z`. To get the clock that Deephaven uses, call [`currentClock`](../datetime/currentClock.md).

The resolution depends on the Java virtual machine (JVM) and the clock, and is at least as fine as that of [`currentTimeMicros`](./currentTimeMicros.md) and [`currentTimeMillis`](./currentTimeMillis.md).

## Syntax

```groovy syntax
currentClock().currentTimeNanos()
```

## Parameters

This method takes no parameters.

## Returns

The number of nanoseconds since the Unix epoch, `1970-01-01T00:00:00Z`, as a `long`.

## Examples

The following example gets the current clock with [`currentClock`](../datetime/currentClock.md) and prints its time in nanoseconds.

```groovy order=:log
println currentClock().currentTimeNanos()
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [`currentClock`](../datetime/currentClock.md)
- [`currentTimeMillis`](./currentTimeMillis.md)
- [`currentTimeMicros`](./currentTimeMicros.md)
- [`instantMillis`](./instantMillis.md)
- [`instantNanos`](./instantNanos.md)
- [`Clock` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html)
- [`currentTimeNanos` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html#currentTimeNanos())
