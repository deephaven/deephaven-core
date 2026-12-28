---
title: currentTimeMicros
---

`currentTimeMicros` is a method of a [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html). It returns the clock's current time as the number of microseconds since the Unix epoch, `1970-01-01T00:00:00Z`. To get the clock that Deephaven uses, call [`currentClock`](../datetime/currentClock.md).

The resolution depends on the Java virtual machine (JVM) and the clock, and is at least as fine as that of [`currentTimeMillis`](./currentTimeMillis.md).

## Syntax

```groovy syntax
currentClock().currentTimeMicros()
```

## Parameters

This method takes no parameters.

## Returns

The number of microseconds since the Unix epoch, `1970-01-01T00:00:00Z`, as a `long`.

## Examples

The following example gets the current clock with [`currentClock`](../datetime/currentClock.md) and prints its time in microseconds.

```groovy order=:log
println currentClock().currentTimeMicros()
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [`currentClock`](../datetime/currentClock.md)
- [`currentTimeMillis`](./currentTimeMillis.md)
- [`currentTimeNanos`](./currentTimeNanos.md)
- [`instantMillis`](./instantMillis.md)
- [`instantNanos`](./instantNanos.md)
- [`Clock` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html)
- [`currentTimeMicros` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html#currentTimeMicros())
