---
title: isBeforeOrEqual
---

`isBeforeOrEqual` compares two [date-time](../../query-language/types/date-time.md) values and returns `true` if the first comes before the second, or if the two are equal.

Two [`ZonedDateTime`](../../query-language/types/date-time.md#zoneddatetime) values are equal only if they are also in the same time zone. If they represent the same instant in different time zones, `isBeforeOrEqual` returns `false`. To compare values in different time zones, convert each one to an [`Instant`](../../query-language/types/date-time.md#instant) with [`toInstant`](./toInstant.md) first.

## Syntax

```groovy syntax
isBeforeOrEqual(instant1, instant2)
isBeforeOrEqual(dateTime1, dateTime2)
```

## Parameters

<ParamTable>
<Param name="instant1" type="Instant">

The first instant to compare.

</Param>
<Param name="instant2" type="Instant">

The second instant to compare.

</Param>
<Param name="dateTime1" type="ZonedDateTime">

The first zoned date-time to compare.

</Param>
<Param name="dateTime2" type="ZonedDateTime">

The second zoned date-time to compare.

</Param>
</ParamTable>

## Returns

A `boolean` value:

- `true` if the first date-time comes before the second, or if the two are equal.
- `false` if the first date-time comes after the second, or if either input is `null`.

The `<=` operator in a [query string](../../../how-to-guides/query-string-overview.md) handles [`null`](../../query-language/types/nulls.md) differently. It treats `null` as less than any other value.

## Examples

The following example compares [`Instant`](../../query-language/types/date-time.md#instant) values. The last comparison is between two equal values.

```groovy order=:log
instant1 = parseInstant("2022-01-01T00:00:00 ET")
instant2 = parseInstant("2022-01-02T00:00:00 ET")
instant3 = parseInstant("2022-01-02T00:00:00 ET")

println isBeforeOrEqual(instant1, instant2)
println isBeforeOrEqual(instant2, instant1)
println isBeforeOrEqual(instant2, instant3)
```

The following example uses `isBeforeOrEqual` in a [query string](../../../how-to-guides/query-string-overview.md) to compare each timestamp in a table to noon. The second row is exactly noon, so its result is `true`.

```groovy order=source
source = emptyTable(3).update(
    "Timestamp = '2024-02-28T11:00:00 ET' + ii * HOUR",
    "NoonOrEarlier = isBeforeOrEqual(Timestamp, '2024-02-28T12:00:00 ET')"
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Query language built-in constants](../../../how-to-guides/built-in-constants.md)
- [An overview of query strings](../../../how-to-guides/query-string-overview.md)
- [Date-time literals in query strings](../../../how-to-guides/date-time-literals.md)
- [Date-time type](../../query-language/types/date-time.md)
- [Nulls](../../query-language/types/nulls.md)
- [`isBefore`](./isBefore.md)
- [`isAfter`](./isAfter.md)
- [`isAfterOrEqual`](./isAfterOrEqual.md)
- [`parseInstant`](./parseInstant.md)
- [`toInstant`](./toInstant.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/time/DateTimeUtils.html#isBeforeOrEqual(java.time.Instant,java.time.Instant))
