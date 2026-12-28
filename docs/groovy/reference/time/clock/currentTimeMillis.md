---
title: currentTimeMillis
---

`currentTimeMillis` is a method of a [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html). It returns the clock's current time as the number of milliseconds since the Unix epoch, `1970-01-01T00:00:00Z`. To get the clock that Deephaven uses, call [`currentClock`](../datetime/currentClock.md).

The resolution depends on the Java virtual machine (JVM) and the clock.

## Syntax

```groovy syntax
currentClock().currentTimeMillis()
```

## Parameters

This method takes no parameters.

## Returns

The number of milliseconds since the Unix epoch, `1970-01-01T00:00:00Z`, as a `long`.

## Examples

The following example gets the current clock with [`currentClock`](../datetime/currentClock.md) and prints its time in milliseconds.

```groovy order=:log
println currentClock().currentTimeMillis()
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [`currentClock`](../datetime/currentClock.md)
- [`currentTimeMicros`](./currentTimeMicros.md)
- [`currentTimeNanos`](./currentTimeNanos.md)
- [`instantMillis`](./instantMillis.md)
- [`instantNanos`](./instantNanos.md)
- [`Clock` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html)
- [`currentTimeMillis` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html#currentTimeMillis())
