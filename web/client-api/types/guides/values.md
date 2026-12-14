---
title: Values
---

# Values

A JavaScript [`Number`](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Number) is a
64-bit float, exact only for integers up to 2^53, and a JavaScript
[`Date`](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Date) keeps only milliseconds.
Column types that do not fit arrive wrapped, so no precision is lost on the way to the client; a null cell is `null`.

The API does not use JavaScript's
[`BigInt`](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/BigInt) at this time.

This table shows how every column type arrives in JavaScript:

| Column type | Value in JavaScript |
|---|---|
| `int`, `short`, `byte`, `float`, `double` | `number` |
| `char` | `number`, the UTF-16 code |
| `boolean` | `boolean` |
| `String` | `string` |
| `long` | {@link dh.LongWrapper} |
| `Instant`, `ZonedDateTime` | {@link dh.DateWrapper}, the point in time; a `ZonedDateTime`'s time zone is not sent |
| `LocalDate` | {@link dh.LocalDateWrapper} |
| `LocalTime` | {@link dh.LocalTimeWrapper} |
| `BigDecimal` | {@link dh.BigDecimalWrapper} |
| `BigInteger` | {@link dh.BigIntegerWrapper} |
| arrays | a JavaScript array of the element values |
| all other types, such as `Duration` | `string`, the server's text for the value |

This example reads one row with a value of each wrapped type, and prints what each wrapper gives: exact text, the
nearest JavaScript value, or the value's fields:

{@includeCode ../examples/use-cases.ts#readValues}

## 64-bit integers

{@link dh.LongWrapper.toString | toString} gives the exact value, and {@link dh.LongWrapper.asNumber | asNumber} the
nearest `number`, which differs past 2^53. {@link dh.LongWrapper.ofString | LongWrapper.ofString} makes a
`LongWrapper` from a string, for any method that takes a row position or a `long` value.

To retain precision, wrapper's `valueOf` is its text, so JavaScript operators treat it as a string: with wrappers of 9
and 10, `+` gives `"910"` and `<` is `false`, and two wrappers of the same value are not `===`. Compare and add
`asNumber` results where the values fit in 2^53.

## Dates and times

A {@link dh.DateWrapper} holds a point in time, in nanoseconds; {@link dh.DateWrapper.asDate | asDate} converts it to
a `Date`, keeping milliseconds, and {@link dh.DateWrapper.ofJsDate | DateWrapper.ofJsDate} goes the other way. A
{@link dh.LocalDateWrapper} gives its year, month, and day, and a {@link dh.LocalTimeWrapper} its hour, minute, second,
and nanosecond, with no time zone.

## Big numbers

{@link dh.BigDecimalWrapper} and {@link dh.BigIntegerWrapper} give their exact value as a string with `toString`, and an
approximate `number` with `asNumber`.

## Formatting

The `dh.i18n` classes format and parse values with the same Java-style patterns the Deephaven server uses, so a UI can
show values the way the server would. {@link dh.i18n.DateTimeFormat} and {@link dh.i18n.NumberFormat} each have a static
`format` and `parse` taking the pattern, and `getFormat`, which returns a format for one pattern, cached for reuse.

{@link dh.i18n.DateTimeFormat.format | DateTimeFormat.format} takes a {@link dh.DateWrapper} or {@link dh.LongWrapper}
of nanoseconds, a `Date`, or a number or string of nanoseconds, and formats it down to the nanosecond in the given
{@link dh.i18n.TimeZone | TimeZone}, or in the browser's or runtime's local zone without one.
{@link dh.i18n.DateTimeFormat.parse | DateTimeFormat.parse} reads text back into a {@link dh.DateWrapper}.

{@link dh.i18n.NumberFormat.format | NumberFormat.format} takes a `number`, a {@link dh.LongWrapper}, a
{@link dh.BigDecimalWrapper} or a {@link dh.BigIntegerWrapper}. {@link dh.i18n.NumberFormat.parse | NumberFormat.parse}
reads text back into a `number`.

{@link dh.i18n.TimeZone.getTimeZone | TimeZone.getTimeZone} takes a standard zone ID, such as `America/New_York` or
`Europe/Berlin`, or an abbreviation such as `ET`; an unknown code throws.

{@link dh.LocalDateWrapper} and {@link dh.LocalTimeWrapper} are not accepted by either class; their `toString` gives
`yyyy-MM-dd` and `HH:mm:ss.nnnnnnnnn` text, and their getters give each field to format another way.

## Arrays

Array columns can hold far more than a display needs. The {@link dh.DataOptions.previewOptions | previewOptions} of a
snapshot or subscription limit what the server sends: {@link dh.PreviewOptions.array | array} sends at most that many
elements of each array, plus one more when there are more, so the client can show that the array continues.

{@includeCode ../examples/use-cases.ts#previewArrays}
