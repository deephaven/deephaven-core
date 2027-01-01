---
title: setClock
---

`setClock` sets the [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html) that Deephaven uses to compute the current time. Use it to replace the system clock with a custom clock, such as a simulated clock for testing time-based queries.

The clock is global. It affects [`now`](./now.md), [`today`](./today.md), and every other method that reads the [current clock](./currentClock.md), in every query on the server. It does not affect [`nowSystem`](./nowSystem.md), which always reads the system clock. A [time table](../../table-operations/create/timeTable.md) keeps the clock that was current when the table was created.

[`today`](./today.md) remembers the current date in each time zone until that day ends. If the clock moves back to an earlier date, [`today`](./today.md) can keep returning the later date.

A replayer does not use this clock. To replay a table as if its data were live, see [the guide to replaying table data](../../../how-to-guides/replay-data.md).

## Syntax

```groovy syntax
setClock(clock)
```

## Parameters

<ParamTable>
<Param name="clock" type="Clock">

The [`Clock`](/core/javadoc/io/deephaven/base/clock/Clock.html) used to compute the current time. If `null`, Deephaven uses the system clock.

</Param>
</ParamTable>

## Returns

This method does not return a value.

## Examples

The following example creates a clock that always returns the same time and sets it as the current clock. [`now`](./now.md) then returns that time, which prints in UTC as `2024-01-01T14:30:00Z`. Passing `null` to `setClock` restores the system clock, so the second call to [`now`](./now.md) returns the actual time.

```groovy order=:log
import io.deephaven.base.clock.Clock

fixedTime = parseInstant("2024-01-01T09:30:00 ET")

fixedClock = [
    currentTimeMillis: { epochMillis(fixedTime) },
    currentTimeMicros: { epochMicros(fixedTime) },
    currentTimeNanos: { epochNanos(fixedTime) },
    instantMillis: { fixedTime },
    instantNanos: { fixedTime }
] as Clock

setClock(fixedClock)
println now()

setClock(null)
println now()
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [Replay table data](../../../how-to-guides/replay-data.md)
- [`currentClock`](./currentClock.md)
- [`now`](./now.md)
- [`nowSystem`](./nowSystem.md)
- [`today`](./today.md)
- [`parseInstant`](./parseInstant.md)
- [`epochMillis`](./epochMillis.md)
- [`epochMicros`](./epochMicros.md)
- [`epochNanos`](./epochNanos.md)
- [`timeTable`](../../table-operations/create/timeTable.md)
- [`Clock` Javadoc](/core/javadoc/io/deephaven/base/clock/Clock.html)
- [`setClock` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#setClock(io.deephaven.base.clock.Clock))
