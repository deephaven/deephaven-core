---
title: ema_time
---

`ema_time` creates a time-based exponential moving average (EMA) for an [`update_by`](./updateBy.md) table operation. A time-based EMA decays by the time elapsed between rows. For a tick-based EMA, see [`ema_tick`](./ema-tick.md). The formula for the time-based EMA of a column $X$ is:

$a_i = e^{\frac{-dt_i}{\tau}}$

$\bar{x}_0 = x_0$

$\bar{x}_i = a_i*\bar{x}_{i-1} + (1-a_i)*x_i$

Where:

- $i$ numbers the usable rows in the table. A usable row has a non-null timestamp and a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $a_i$ is the decay factor at row $i$.
- $dt_i$ is the difference between time $t_i$ and $t_{i-1}$ in nanoseconds, where $t_i$ is the timestamp at row $i$.
- $\tau$ is `decay_time` in nanoseconds, an [input parameter](#parameters) to the method.
- $\bar{x}_i$ is the EMA of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

## Syntax

```python syntax
ema_time(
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

The time constant of the decay, as an integer number of nanoseconds or a [duration](../../query-language/types/durations.md) string. Use a positive value. Larger values give earlier rows more weight, so the EMA changes more slowly.

A [duration](../../query-language/types/durations.md) string takes one of these forms:

- `"PThh:mm:ss.nnn"`, such as `"PT00:00:00.001"` for 1 millisecond.
- `"PnDTnHnMnS"`, such as `"PT5M"` for 5 minutes or `"P1DT2H"` for 1 day and 2 hours. `n` is a number, `D` is days, `H` is hours, `M` is minutes, and `S` is seconds. Omit the parts that are not needed.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the EMA for, as a string or a sequence of strings:

- `"EmaX = X"` writes the EMA of `X` to a new column, `EmaX`.
- `"X"` replaces `X` with its EMA.
- An empty sequence calculates the EMA for every numeric and `char` column in the table except the grouping columns.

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

By default, a row that is not usable is skipped. A skipped row repeats the previous EMA value. When no usable row precedes it, the result is null.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). Its [`on_null` and `on_nan` parameters](./OperationControl.md#parameters) accept these settings:

- `SKIP`, the default, skips the row.
- `RESET` clears the EMA. The result for that row is null, and the next usable row starts a new EMA.
- `THROW` makes the operation fail.
- `POISON` applies only to [NaN](../../query-language/types/NaNs.md) values. It makes the EMA [NaN](../../query-language/types/NaNs.md) from that row on. If `on_null` is `RESET`, a later [null](../../query-language/types/nulls.md) value clears it.

The [`OperationControl` examples](./OperationControl.md#examples) show these settings with [`ema_tick`](./ema-tick.md).

Timestamps affect the EMA as follows:

- **Null timestamp**: A row with a valid value is skipped, whatever the [`OperationControl`](./OperationControl.md) settings are.
- **Same timestamp as the previous usable row**: No time has passed, so the row repeats the previous EMA value.
- **First usable row after a [`RESET`](./OperationControl.md#parameters)**: The row starts a new EMA at its own value, even if its timestamp repeats an earlier one.
- **Earlier timestamp than a preceding row in the same group**: In a static table, this always causes an exception, even when the value in either row is [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md), or when a [`RESET`](./OperationControl.md#parameters) comes between the rows. In a refreshing table, those cases might not cause an exception if the rows arrive in different updates.

`ema_time` can fail when `on_nan` is `POISON` and a [NaN](../../query-language/types/NaNs.md) value comes before the first usable row in a group, or before the first usable row after a [`RESET`](./OperationControl.md#parameters). Tick-based operations do not have this restriction.

## Examples

### One EMA column, no groups

The following example calculates the time-based EMA of the `X` column with a `decay_time` of 5 seconds and writes the result to the `EmaX` column. No grouping columns are given, so the EMA covers all rows. The rows are one second apart, except for a 30-second gap before the sixth row.

```python order=result,source
from deephaven.updateby import ema_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + (i < 5 ? i : i + 29) * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
    ]
)

result = source.update_by(
    ops=[ema_time(ts_col="Timestamp", decay_time="PT00:00:05", cols=["EmaX = X"])]
)
```

The 30-second gap leaves earlier rows with almost no weight, so `EmaX` jumps from well below `X` in the fifth row to almost equal to `X` in the sixth.

### One EMA column, one grouping column

The following example extends [One EMA column, no groups](#one-ema-column-no-groups), which computes the EMA of `X` with a 5-second `decay_time`. It passes `Letter` as the grouping column in the `by` argument, so `ema_time` calculates the EMA separately for each letter.

```python order=result,source
from deephaven.updateby import ema_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + (i < 5 ? i : i + 29) * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
    ]
)

result = source.update_by(
    ops=[ema_time(ts_col="Timestamp", decay_time="PT00:00:05", cols=["EmaX = X"])],
    by=["Letter"],
)
```

### Multiple EMA columns, multiple grouping columns

The following example extends [One EMA column, one grouping column](#one-ema-column-one-grouping-column) in two ways. It calculates the EMA of both `X` and `Y` in a single [`UpdateByOperation`](./updateBy.md#parameters). It also groups on unique combinations of the `Letter` and `Truth` columns.

```python order=result,source
from deephaven.updateby import ema_time
from deephaven import empty_table

source = empty_table(60).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = i",
    ]
)

result = source.update_by(
    ops=[
        ema_time(
            ts_col="Timestamp", decay_time="PT00:00:05", cols=["EmaX = X", "EmaY = Y"]
        )
    ],
    by=["Letter", "Truth"],
)
```

### Multiple EMA operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EMA columns, multiple grouping columns](#multiple-ema-columns-multiple-grouping-columns). It creates a separate [`UpdateByOperation`](./updateBy.md#parameters) for each of `X` and `Y`, with a `decay_time` of 5 seconds for `X` and 3 seconds for `Y`. Each output column name includes its `decay_time`.

```python order=result,source
from deephaven.updateby import ema_time
from deephaven import empty_table

source = empty_table(60).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = i",
    ]
)

ema_x = ema_time(ts_col="Timestamp", decay_time="PT5S", cols=["EmaX5sec = X"])
ema_y = ema_time(ts_col="Timestamp", decay_time="PT3S", cols=["EmaY3sec = Y"])

result = source.update_by(ops=[ema_x, ema_y], by=["Letter", "Truth"])
```

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to calculate an EMA](../../../how-to-guides/rolling-aggregations.md#exponential-moving-aggregations)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`ema_tick`](./ema-tick.md)
- [`OperationControl`](./OperationControl.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.ema_time)
