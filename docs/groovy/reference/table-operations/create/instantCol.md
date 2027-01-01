---
title: instantCol
---

The `instantCol` method creates a column containing Java [`Instant`](../../query-language/types/date-time.md#instant) date-time values.

> [!NOTE]
> Pass the column that `instantCol` returns to [`newTable`](./newTable.md) to create a table.

## Syntax

```groovy syntax
instantCol(name, data...)
```

## Parameters

<ParamTable>
<Param name="name" type="String">

The name of the new column.

</Param>
<Param name="data" type="Instant...">

The column values. To create an [`Instant`](../../query-language/types/date-time.md#instant) from a date-time string, use [`parseInstant`](../../time/datetime/parseInstant.md). Use `null` to store a [null](../../query-language/types/nulls.md) value. When `null` is the only value, cast it, as in `instantCol("X", (Instant) null)`. A bare `null` as the only argument throws a `NullPointerException`.

</Param>
</ParamTable>

## Returns

A [`ColumnHolder`](/core/javadoc/io/deephaven/engine/table/impl/util/ColumnHolder.html).

## Example

The following example uses [`newTable`](./newTable.md) to create a table with a single column of [date-times](../../query-language/types/date-time.md) named `DateTimes`. It creates the first three values with [`parseInstant`](../../time/datetime/parseInstant.md). The last value is `null`, so the fourth row holds a [null](../../query-language/types/nulls.md) date-time.

```groovy
firstTime = parseInstant("2021-07-04T08:00:00 ET")
secondTime = parseInstant("2021-09-06T12:30:00 ET")
thirdTime = parseInstant("2021-12-25T21:15:00 ET")

result = newTable(
    instantCol("DateTimes", firstTime, secondTime, thirdTime, null)
)
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [Create static tables](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Date-time types](../../query-language/types/date-time.md)
- [`newTable`](./newTable.md)
- [Nulls](../../query-language/types/nulls.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`TableTools.instantCol` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#instantCol(java.lang.String,java.time.Instant...))
- [`ColumnHolder` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/ColumnHolder.html)
