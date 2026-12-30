---
title: ems_time
---

`ems_time` creates a time-based exponential moving sum (EMS) for an [`update_by`](./updateBy.md) table operation. A time-based EMS decays by the time between rows: the contribution of each value shrinks as later rows move further from it in time. For a tick-based EMS, see [`ems_tick`](./ems-tick.md).

An EMS reflects both the size and the number of recent values. For a smoothed value on the same scale as the data, use an exponential moving average with [`ema_time`](./ema-time.md).

The formula for the time-based EMS of a column $X$ is:

$a_i = e^{\frac{-dt_i}{\tau}}$

$\mathcal{S}_0 = x_0$

$\mathcal{S}_i = a_i*\mathcal{S}_{i-1} + x_i$

Where:

- $i$ numbers the usable rows in the table. A usable row has a non-null timestamp and a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $a_i$ is the decay factor at row $i$.
- $dt_i$ is the difference between time $t_i$ and $t_{i-1}$ in nanoseconds, where $t_i$ is the timestamp at row $i$.
- $\tau$ is `decay_time` in nanoseconds, an [input parameter](#parameters) to the method.
- $\mathcal{S}_i$ is the EMS of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

## Syntax

```python syntax
ems_time(
    ts_col: str,
    decay_time: int | str,
    cols: str | Sequence[str],
    op_control: OperationControl | None = None,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="ts_col" type="str">

The name of the column containing timestamps. The column must be an [`Instant`](../../query-language/types/date-time.md#instant) column or a `long` column of nanosecond values. To use a `ZonedDateTime` column, first convert it to an [`Instant`](../../query-language/types/date-time.md#instant) column with [`toInstant`](../../query-language/query-library/auto-imported/time.md) in an [`update`](../select/update.md) call. Within each group, non-null timestamps must not decrease from one row to the next.

</Param>
<Param name="decay_time" type="int | str">

The time constant of the decay, as an integer number of nanoseconds or a [duration](../../query-language/types/durations.md) string. Use a positive value. Larger values make the contributions of earlier rows decay more slowly.

A [duration](../../query-language/types/durations.md) string takes one of these forms:

- `"PThh:mm:ss.nnn"`, such as `"PT00:00:00.001"` for 1 millisecond.
- `"PnDTnHnMnS"`, such as `"PT5M"` for 5 minutes or `"P1DT2H"` for 1 day and 2 hours. `n` is a number, `D` is days, `H` is hours, `M` is minutes, and `S` is seconds. Omit the parts that are not needed.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the EMS for, as a string or a sequence of strings:

- `"EmsX = X"` writes the EMS of `X` to a new column, `EmsX`.
- `"X"` replaces `X` with its EMS.
- An empty sequence calculates the EMS for every numeric and `char` column in the table except the grouping columns.

If the timestamp column is a `long` column, list the other columns explicitly. An empty `cols`, or one that uses the timestamp column as an input, causes the operation to fail.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
<Param name="op_control" optional type="OperationControl | None">

Defines how [null](../../query-language/types/nulls.md) values, [NaN](../../query-language/types/NaNs.md) values, and the precision of `BigDecimal` and `BigInteger` calculations are handled. The default value is `None`, which uses the default [`OperationControl`](./OperationControl.md) settings: [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are skipped, and the precision is `DECIMAL128`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Null, NaN, and timestamp handling

By default, a row that is not usable is skipped. A skipped row repeats the previous EMS value. When no usable row precedes it, the result is null.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with [`ema_tick`](./ema-tick.md).

Timestamps affect the EMS as follows:

- **Null timestamp**: A row with a valid value is skipped, whatever the [`OperationControl`](./OperationControl.md) settings are.
- **Same timestamp as the previous usable row**: No time has passed, so the EMS does not decay. The effect of the row's value depends on the type of the input column:
  - `byte`, `short`, `int`, `long`, `char`, and `BigInteger`: The value is added to the EMS.
  - `float`, `double`, and `BigDecimal`: The value is not added, and the row repeats the previous EMS value.
- **First usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors)**: `RESET` clears the EMS at a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value. The next usable row starts a new EMS at its own value, even if its timestamp repeats an earlier one.
- **Earlier timestamp than a preceding row in the same group**: In a static table, this always causes an exception, even when the value in either row is [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md), or when a [`RESET`](./OperationControl.md#bad-data-behaviors) comes between the rows. In a refreshing table, those cases might not cause an exception if the rows arrive in different updates.

`ems_time` can fail when `on_nan` is `POISON` and a [NaN](../../query-language/types/NaNs.md) value comes before the first usable row in a group, or before the first usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors). Tick-based operations do not have this restriction.

## Examples

### One EMS column, no groups

The following example calculates the time-based EMS of the `X` column with a `decay_time` of 5 seconds and writes the result to the `EmsX` column. No grouping columns are given, so the EMS covers all rows. The rows are one second apart, except for a 30-second gap before the sixth row.

```python order=result,source
from deephaven.updateby import ems_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + (i < 5 ? i : i + 29) * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
    ]
)

result = source.update_by(
    ops=[ems_time(ts_col="Timestamp", decay_time="PT00:00:05", cols="EmsX = X")]
)
```

During the 30-second gap, the contributions of earlier rows decay almost to zero, so `EmsX` drops to just above `X` in the sixth row.

### One EMS column, one grouping column

The following example extends [One EMS column, no groups](#one-ems-column-no-groups), which computes the EMS of `X` with a `decay_time` of 5 seconds. It passes `Letter` as the grouping column in the `by` argument, so `ems_time` calculates the EMS separately for each letter.

```python order=result,source
from deephaven.updateby import ems_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + (i < 5 ? i : i + 29) * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
    ]
)

result = source.update_by(
    ops=[ems_time(ts_col="Timestamp", decay_time="PT00:00:05", cols="EmsX = X")],
    by=["Letter"],
)
```

### Multiple EMS columns, multiple grouping columns

The following example extends [One EMS column, one grouping column](#one-ems-column-one-grouping-column) in two ways. It calculates the EMS of both `X` and `Y` in a single [`UpdateByOperation`](./updateBy.md#parameters). It also groups on unique combinations of the `Letter` and `Truth` columns.

```python order=result,source
from deephaven.updateby import ems_time
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = randomInt(0, 25)",
    ]
)

result = source.update_by(
    ops=[
        ems_time(
            ts_col="Timestamp",
            decay_time="PT00:00:05",
            cols=["EmsX = X", "EmsY = Y"],
        )
    ],
    by=["Letter", "Truth"],
)
```

### Multiple EMS operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EMS columns, multiple grouping columns](#multiple-ems-columns-multiple-grouping-columns). It creates a separate [`UpdateByOperation`](./updateBy.md#parameters) for each of `X` and `Y`, with a `decay_time` of 1 minute for `X` and 5 seconds for `Y`. Each output column name includes its `decay_time`.

```python order=result,source
from deephaven.updateby import ems_time
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = randomInt(0, 25)",
    ]
)

ems_x = ems_time(ts_col="Timestamp", decay_time="PT1M", cols=["EmsX1min = X"])
ems_y = ems_time(ts_col="Timestamp", decay_time="PT5S", cols=["EmsY5sec = Y"])

result = source.update_by(ops=[ems_x, ems_y], by=["Letter", "Truth"])
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to use exponential moving aggregations](../../../how-to-guides/rolling-aggregations.md#exponential-moving-aggregations)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [Durations](../../query-language/types/durations.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`ems_tick`](./ems-tick.md)
- [`ema_tick`](./ema-tick.md)
- [`ema_time`](./ema-time.md)
- [`OperationControl`](./OperationControl.md)
- [Date-time types](../../query-language/types/date-time.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.ems_time)
