---
title: today
---

`today` returns the current date as a string, according to the [current clock](./currentClock.md). The current clock is the system clock unless [`setClock`](./setClock.md) has set a different one.

## Syntax

```groovy syntax
today()
today(timeZone)
```

## Parameters

<ParamTable>
<Param name="timeZone" type="ZoneId" optional>

The time zone in which to find the current date. If omitted, `today` uses the system default time zone. To create a `ZoneId`, use [`timeZone`](./timeZone.md).

</Param>
</ParamTable>

## Returns

The current date as a `String` in the format `yyyy-MM-dd`, or `null` if `timeZone` is `null`.

The method remembers the current date in each time zone until that day ends. If [`setClock`](./setClock.md) moves the clock back to an earlier date, `today` can keep returning the later date.

## Examples

The following example prints the current date in the system default time zone and in the `ET` time zone.

```groovy order=:log
println today()
println today(timeZone("ET"))
```

The result is a string. To get the current date as a `LocalDate`, use [`todayLocalDate`](/core/javadoc/io/deephaven/time/DateTimeUtils.html#todayLocalDate()) instead. The following example uses it to get the previous day.

```groovy order=:log
println todayLocalDate().minusDays(1)
```

## Related documentation

- [Work with time](../../../conceptual/time-in-deephaven.md)
- [`currentClock`](./currentClock.md)
- [`setClock`](./setClock.md)
- [`now`](./now.md)
- [`timeZone`](./timeZone.md)
- [`todayLocalDate` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#todayLocalDate())
- [`today` Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#today())
