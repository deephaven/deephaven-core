---
title: OperationControl
---

`OperationControl` is a Python class that sets how some [`UpdateByOperation`](./updateBy.md#parameters) objects used in an [`update_by`](./updateBy.md) table operation handle [null values](../../query-language/types/nulls.md) and [NaN values](../../query-language/types/NaNs.md). It also sets the precision those operations use for Java `BigDecimal` and `BigInteger` values. The following functions, each of which creates an [`UpdateByOperation`](./updateBy.md#parameters), accept an `OperationControl`:

- [`ema_tick`](./ema-tick.md)
- [`ema_time`](./ema-time.md)
- [`emmax_tick`](./emmax-tick.md)
- [`emmax_time`](./emmax-time.md)
- [`emmin_tick`](./emmin-tick.md)
- [`emmin_time`](./emmin-time.md)
- [`ems_tick`](./ems-tick.md)
- [`ems_time`](./ems-time.md)
- [`emstd_tick`](./emstd-tick.md)
- [`emstd_time`](./emstd-time.md)

Each of these functions takes an `OperationControl` through its `op_control` parameter.

## Syntax

```python syntax
OperationControl(
    on_null: BadDataBehavior = BadDataBehavior.SKIP,
    on_nan: BadDataBehavior = BadDataBehavior.SKIP,
    big_value_context: MathContext = MathContext.DECIMAL128
) -> OperationControl
```

## Parameters

<ParamTable>
<Param name="on_null" type="BadDataBehavior">

Defines how an [`UpdateByOperation`](./updateBy.md#parameters) handles [null values](../../query-language/types/nulls.md) it encounters. `SKIP` is the default. The available values are listed in [Bad data behaviors](#bad-data-behaviors).

</Param>
<Param name="on_nan" type="BadDataBehavior">

Defines how an [`UpdateByOperation`](./updateBy.md#parameters) handles [NaN values](../../query-language/types/NaNs.md) it encounters. `SKIP` is the default. The available values are listed in [Bad data behaviors](#bad-data-behaviors).

</Param>
<Param name="big_value_context" type="MathContext">

Defines the precision and rounding an [`UpdateByOperation`](./updateBy.md#parameters) uses for Java `BigDecimal` and `BigInteger` values. The default value is `DECIMAL128`. The following [`MathContext`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.MathContext) values are available:

- `DECIMAL32`: IEEE 754R Decimal32 precision, with 7 digits and `HALF_EVEN` rounding.
- `DECIMAL64`: IEEE 754R Decimal64 precision, with 16 digits and `HALF_EVEN` rounding.
- `DECIMAL128`: IEEE 754R Decimal128 precision, with 34 digits and `HALF_EVEN` rounding.
- `UNLIMITED`: Unlimited precision, with `HALF_UP` rounding. [`emstd_tick`](./emstd-tick.md) and [`emstd_time`](./emstd-time.md) throw an exception with this setting when a square root has no exact decimal value.

</Param>
</ParamTable>

## Bad data behaviors

Bad data means a [null value](../../query-language/types/nulls.md) for `on_null` and a [NaN value](../../query-language/types/NaNs.md) for `on_nan`. Each behavior applies per bucket. A bucket is the set of rows that share the same key values in the columns passed to the `by` parameter of [`update_by`](./updateBy.md#parameters), or the whole table when no `by` columns are given. The following [`BadDataBehavior`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.BadDataBehavior) values are available:

- `POISON`: Let a NaN value propagate into the result, so the output becomes NaN. `POISON` takes effect only for [NaN values](../../query-language/types/NaNs.md). For [null values](../../query-language/types/nulls.md), it behaves like `SKIP`.
- `RESET`: Clear the operation's running state for the bucket when the operation encounters bad data, so the calculation starts over at the next valid value. For example, [`ema_tick`](./ema-tick.md) and [`ema_time`](./ema-time.md) discard the exponential moving average (EMA) they have accumulated, and the output for that row is null.
- `SKIP`: Ignore the bad value and leave the state unchanged. The output for that row repeats the bucket's previous result.
- `THROW`: Throw an exception and abort processing when the operation encounters bad data.

`OperationControl` applies only to the values in the input columns. For time-based operations, a row with a valid value and a null timestamp is always skipped. In a static table, timestamps that decrease within a bucket always cause an exception. In a refreshing table, a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value, or a `RESET`, can prevent the exception if the rows arrive in different updates.

## Returns

An `OperationControl` to pass to the `op_control` parameter of one of the functions listed above.

## Examples

The following example calls [`ema_tick`](./ema-tick.md) without `op_control`, so it uses the default settings of [`BadDataBehavior.SKIP`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.BadDataBehavior) and [`MathContext.DECIMAL128`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.MathContext). [`ema_tick`](./ema-tick.md) skips [null values](../../query-language/types/nulls.md) in the `source` table.

```python order=source,result
from deephaven.updateby import ema_tick
from deephaven import empty_table

source = empty_table(25).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i % 5 == 0) ? NULL_INT : randomInt(0, 100)",
    ]
)
result = source.update_by(ops=[ema_tick(decay_ticks=5, cols=["EmaX = X"])], by="Letter")
```

On each [null](../../query-language/types/nulls.md) row, `EmaX` repeats the bucket's previous EMA. Row 0 has no earlier value in bucket `A`, so its `EmaX` is null.

The following example sets `op_control` to use [`BadDataBehavior.RESET`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.BadDataBehavior) for [null values](../../query-language/types/nulls.md), so each bucket's [exponential moving average (EMA)](./ema-tick.md) restarts after a [null value](../../query-language/types/nulls.md).

```python order=source,result
from deephaven.updateby import ema_tick, OperationControl, BadDataBehavior
from deephaven import empty_table

source = empty_table(25).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i % 5 == 0) ? NULL_INT : randomInt(0, 100)",
    ]
)

ema_w_opcontrol = [
    ema_tick(
        decay_ticks=5,
        cols=["EmaX = X"],
        op_control=OperationControl(on_null=BadDataBehavior.RESET),
    )
]

result = source.update_by(ops=ema_w_opcontrol, by="Letter")
```

On each [null](../../query-language/types/nulls.md) row, `EmaX` is null, and the next row in that bucket starts a new EMA from its `X` value.

The following example sets `op_control` to use [`BadDataBehavior.RESET`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.BadDataBehavior) for [NaN values](../../query-language/types/NaNs.md), so each bucket's [EMA](./ema-tick.md) restarts after a [NaN value](../../query-language/types/NaNs.md).

```python order=source,result
from deephaven.updateby import ema_tick, OperationControl, BadDataBehavior
from deephaven import empty_table

source = empty_table(25).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i % 5 == 0) ? NAN_DOUBLE : randomDouble(0, 100)",
    ]
)

ema_w_opcontrol = [
    ema_tick(
        decay_ticks=5,
        cols=["EmaX = X"],
        op_control=OperationControl(on_nan=BadDataBehavior.RESET),
    )
]

result = source.update_by(ops=ema_w_opcontrol, by="Letter")
```

On each [NaN](../../query-language/types/NaNs.md) row, `EmaX` is null, and the next row in that bucket starts a new EMA from its `X` value.

The following example sets `op_control` to use [`BadDataBehavior.POISON`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.BadDataBehavior) when [NaN values](../../query-language/types/NaNs.md) occur. Each bucket's [EMA](./ema-tick.md) becomes NaN at the bucket's first [NaN value](../../query-language/types/NaNs.md) and stays NaN for the rest of the bucket's rows.

```python order=source,result
from deephaven.updateby import ema_tick, OperationControl, BadDataBehavior
from deephaven import empty_table

source = empty_table(25).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i % 5 == 0) ? NAN_DOUBLE : randomDouble(0, 100)",
    ]
)

ema_w_opcontrol = [
    ema_tick(
        decay_ticks=5,
        cols=["EmaX = X"],
        op_control=OperationControl(on_nan=BadDataBehavior.POISON),
    )
]

result = source.update_by(ops=ema_w_opcontrol, by="Letter")
```

The following example sets `op_control` to use [`BadDataBehavior.THROW`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.BadDataBehavior) when [null values](../../query-language/types/nulls.md) occur. Column `X` is null in rows 0, 5, 10, 15, and 20, so the query throws an exception.

```python should-fail
from deephaven.updateby import ema_tick, OperationControl, BadDataBehavior
from deephaven import empty_table

source = empty_table(25).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i % 5 == 0) ? NULL_INT : randomInt(0, 100)",
    ]
)

ema_w_opcontrol = [
    ema_tick(
        decay_ticks=5,
        cols=["EmaX = X"],
        op_control=OperationControl(on_null=BadDataBehavior.THROW),
    )
]

result = source.update_by(ops=ema_w_opcontrol, by="Letter")
```

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to handle null, infinity, and not-a-number values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [`ema_tick`](./ema-tick.md)
- [`ema_time`](./ema-time.md)
- [`emmax_tick`](./emmax-tick.md)
- [`emmax_time`](./emmax-time.md)
- [`emmin_tick`](./emmin-tick.md)
- [`emmin_time`](./emmin-time.md)
- [`ems_tick`](./ems-tick.md)
- [`ems_time`](./ems-time.md)
- [`emstd_tick`](./emstd-tick.md)
- [`emstd_time`](./emstd-time.md)
- [`empty_table`](../create/emptyTable.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`BadDataBehavior` Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.BadDataBehavior)
- [`MathContext` Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.MathContext)
- [`OperationControl` Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.OperationControl)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/OperationControl.html)
