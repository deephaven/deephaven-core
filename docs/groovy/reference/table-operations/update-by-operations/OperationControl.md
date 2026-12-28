---
title: OperationControl
---

`OperationControl` is a Java class that sets how some [`UpdateByOperation`](./updateBy.md#parameters) objects used in an [`updateBy`](./updateBy.md) table operation handle [null values](../../query-language/types/nulls.md) and [NaN values](../../query-language/types/NaNs.md). It also sets the precision those operations use for Java `BigDecimal` and `BigInteger` values. The following methods, each of which creates an [`UpdateByOperation`](./updateBy.md#parameters), accept an `OperationControl`:

- [`Ema`](./ema.md)
- [`EmMax`](./em-max.md)
- [`EmMin`](./em-min.md)
- [`Ems`](./ems.md)
- [`EmStd`](./em-std.md)

Each of these methods has overloads that take an `OperationControl` as their first argument, `control`.

## Syntax

```groovy syntax
import java.math.MathContext

opControl = OperationControl.builder()
    .onNullValue(BadDataBehavior.SKIP)
    .onNanValue(BadDataBehavior.SKIP)
    .bigValueContext(MathContext.DECIMAL128)
    .build()
```

## Construction

Create an `OperationControl` by calling [`OperationControl.builder`](/core/javadoc/io/deephaven/api/updateby/OperationControl.html#builder()), setting any of the following options, and calling [`build`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#build()):

- [`onNullValue`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#onNullValue(io.deephaven.api.updateby.BadDataBehavior)): Takes a [`BadDataBehavior`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html) value that sets how the operation handles [null values](../../query-language/types/nulls.md). The default is `SKIP`.
- [`onNanValue`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#onNanValue(io.deephaven.api.updateby.BadDataBehavior)): Takes a [`BadDataBehavior`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html) value that sets how the operation handles [NaN values](../../query-language/types/NaNs.md). The default is `SKIP`.
- [`bigValueContext`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#bigValueContext(java.math.MathContext)): Takes a `MathContext` that sets the precision and rounding used for Java `BigDecimal` and `BigInteger` values. The default is `MathContext.DECIMAL128`.

`MathContext` provides four predefined constants, and [`bigValueContext`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#bigValueContext(java.math.MathContext)) also accepts any other `MathContext` instance. The predefined constants are:

- `DECIMAL32`: IEEE 754R Decimal32 precision, with 7 digits and `HALF_EVEN` rounding.
- `DECIMAL64`: IEEE 754R Decimal64 precision, with 16 digits and `HALF_EVEN` rounding.
- `DECIMAL128`: IEEE 754R Decimal128 precision, with 34 digits and `HALF_EVEN` rounding.
- `UNLIMITED`: Unlimited precision, with `HALF_UP` rounding. [`EmStd`](./em-std.md) throws an exception with this setting when a square root has no exact decimal value.

## Bad data behaviors

Bad data means a [null value](../../query-language/types/nulls.md) for [`onNullValue`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#onNullValue(io.deephaven.api.updateby.BadDataBehavior)) or a [NaN value](../../query-language/types/NaNs.md) for [`onNanValue`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#onNanValue(io.deephaven.api.updateby.BadDataBehavior)). Each behavior applies per bucket. A bucket is the set of rows that share the same key values in the `byColumns` argument of [`updateBy`](./updateBy.md#parameters), or the whole table when no `byColumns` are given. [`BadDataBehavior`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html) has four enum values, each of which sets what the operation does when it encounters bad data:

- `POISON`: Let a NaN value propagate into the result, so the output becomes NaN. `POISON` takes effect only with [`onNanValue`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#onNanValue(io.deephaven.api.updateby.BadDataBehavior)). With [`onNullValue`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#onNullValue(io.deephaven.api.updateby.BadDataBehavior)), it behaves like `SKIP`.
- `RESET`: Clear the operation's running state for the bucket when the operation encounters bad data, so the calculation starts over at the next valid value. For example, [`Ema`](./ema.md) discards the exponential moving average (EMA) it has accumulated, and the output for that row is null.
- `SKIP`: Ignore the bad value and leave the state unchanged. The output for that row repeats the bucket's previous result.
- `THROW`: Throw an exception and abort processing when the operation encounters bad data.

`OperationControl` applies only to the values in the input columns. For time-based operations, a row with a valid value and a null timestamp is always skipped. In a static table, timestamps that decrease within a bucket always cause an exception. In a refreshing table, a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value, or a `RESET`, can prevent the exception if the rows arrive in different updates.

## Returns

An `OperationControl` to pass as the `control` argument of one of the methods listed above.

## Examples

The following example calls [`Ema`](./ema.md) without a `control` argument, so it uses the default settings of [`BadDataBehavior.SKIP`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html) and `MathContext.DECIMAL128`. [`Ema`](./ema.md) skips [null values](../../query-language/types/nulls.md) in the `source` table.

```groovy order=source,result
source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = (i % 5 == 0) ? NULL_INT : randomInt(0, 100)")

result = source.updateBy(Ema(5, "EmaX = X"), "Letter")
```

On each [null](../../query-language/types/nulls.md) row, `EmaX` repeats the bucket's previous EMA. Row 0 has no earlier value in bucket `A`, so its `EmaX` is null.

The following example sets `control` to use [`BadDataBehavior.RESET`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html) for [null values](../../query-language/types/nulls.md), so each bucket's [exponential moving average (EMA)](./ema.md) restarts after a [null value](../../query-language/types/nulls.md).

```groovy order=source,result
ctrl = OperationControl.builder().onNullValue(BadDataBehavior.RESET).build()

source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = (i % 5 == 0) ? NULL_INT : randomInt(0, 100)")

result = source.updateBy(Ema(ctrl, 5, "EmaX = X"), "Letter")
```

On each [null](../../query-language/types/nulls.md) row, `EmaX` is null, and the next row in that bucket starts a new EMA from its `X` value.

The following example sets `control` to use [`BadDataBehavior.RESET`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html) for [NaN values](../../query-language/types/NaNs.md), so each bucket's [EMA](./ema.md) restarts after a [NaN value](../../query-language/types/NaNs.md).

```groovy order=source,result
ctrl = OperationControl.builder().onNanValue(BadDataBehavior.RESET).build()

source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = (i % 5 == 0) ? NAN_DOUBLE : randomDouble(0, 100)")

result = source.updateBy(Ema(ctrl, 5, "EmaX = X"), "Letter")
```

On each [NaN](../../query-language/types/NaNs.md) row, `EmaX` is null, and the next row in that bucket starts a new EMA from its `X` value.

The following example sets `control` to use [`BadDataBehavior.POISON`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html) when [NaN values](../../query-language/types/NaNs.md) occur. Each bucket's [EMA](./ema.md) becomes NaN at the bucket's first [NaN value](../../query-language/types/NaNs.md) and stays NaN for the rest of the bucket's rows.

```groovy order=source,result
ctrl = OperationControl.builder().onNanValue(BadDataBehavior.POISON).build()

source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = (i % 5 == 0) ? NAN_DOUBLE : randomDouble(0, 100)")

result = source.updateBy(Ema(ctrl, 5, "EmaX = X"), "Letter")
```

The following example sets `control` to use [`BadDataBehavior.THROW`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html) when [null values](../../query-language/types/nulls.md) occur. Column `X` is null in rows 0, 5, 10, 15, and 20, so the query throws an exception.

```groovy should-fail
ctrl = OperationControl.builder().onNullValue(BadDataBehavior.THROW).build()

source = emptyTable(25).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = (i % 5 == 0) ? NULL_INT : randomInt(0, 100)")

result = source.updateBy(Ema(ctrl, 5, "EmaX = X"), "Letter")
```

## Related documentation

- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [How to handle null, infinity, and not-a-number values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [`Ema`](./ema.md)
- [`EmMax`](./em-max.md)
- [`EmMin`](./em-min.md)
- [`Ems`](./ems.md)
- [`EmStd`](./em-std.md)
- [`emptyTable`](../create/emptyTable.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [`BadDataBehavior` Javadoc](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html)
- [`OperationControl.Builder` Javadoc](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html)
- [`OperationControl` Javadoc](/core/javadoc/io/deephaven/api/updateby/OperationControl.html)
