---
title: emmin_time
---

`emmin_time` creates a time-based exponential moving minimum (EM Min) for an [`update_by`](./updateBy.md) table operation. A time-based EM Min decays by the time elapsed between rows. For a tick-based EM Min, see [`emmin_tick`](./emmin-tick.md). The formula for the time-based EM Min of a column $X$ is:

$a_i = e^{\frac{-dt_i}{\tau}}$

$\min_0(X) = x_0$

$\min_i(X) = \min(a_i*\min_{i-1}(X), \; x_i)$

Where:

- $i$ numbers the usable rows in the table. A usable row has a non-null timestamp and a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $a_i$ is the decay factor at row $i$.
- $dt_i$ is the difference between time $t_i$ and $t_{i-1}$ in nanoseconds, where $t_i$ is the timestamp at row $i$.
- $\tau$ is `decay_time` in nanoseconds, an [input parameter](#parameters) to the method.
- $\min_i(X)$ is the EM Min of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

Multiplying by $a_i$ moves the previous EM Min toward zero. In a column with only positive values, the EM Min therefore never increases under the default settings, and it approaches zero as time passes. When the EM Min is negative, the decay raises it, so a later value can become the new EM Min even when it is higher than an earlier minimum.

## Syntax

```python syntax
emmin_time(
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

The time constant of the decay, as an integer number of nanoseconds or a [duration](../../query-language/types/durations.md) string. Use a positive value. Larger values make the previous EM Min decay toward zero more slowly.

A [duration](../../query-language/types/durations.md) string takes one of these forms:

- `"PThh:mm:ss.nnn"`, such as `"PT00:00:00.001"` for 1 millisecond.
- `"PnDTnHnMnS"`, such as `"PT5M"` for 5 minutes or `"P1DT2H"` for 1 day and 2 hours. `n` is a number, `D` is days, `H` is hours, `M` is minutes, and `S` is seconds. Omit the parts that are not needed.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the EM Min for, as a string or a sequence of strings:

- `"EmMinX = X"` writes the EM Min of `X` to a new column, `EmMinX`.
- `"X"` replaces `X` with its EM Min.
- An empty sequence calculates the EM Min for every numeric and `char` column in the table except the grouping columns.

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

By default, a row that is not usable is skipped. A skipped row repeats the previous EM Min value. When no usable row precedes it, the result is null.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with [`ema_tick`](./ema-tick.md).

Timestamps affect the EM Min as follows:

- **Null timestamp**: A row with a valid value is skipped, whatever the [`OperationControl`](./OperationControl.md) settings are.
- **Same timestamp as the previous usable row**: No time has passed, so the EM Min does not decay. The effect of the row's value depends on the type of the input column:
  - `byte`, `short`, `int`, `long`, `char`, and `BigInteger`: A lower value becomes the new EM Min.
  - `float`, `double`, and `BigDecimal`: The value has no effect, and the row repeats the previous EM Min value.
- **First usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors)**: `RESET` clears the EM Min at a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value. The next usable row starts a new EM Min at its own value, even if its timestamp repeats an earlier one.
- **Earlier timestamp than a preceding row in the same group**: In a static table, this always causes an exception, even when the value in either row is [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md), or when a [`RESET`](./OperationControl.md#bad-data-behaviors) comes between the rows. In a refreshing table, those cases might not cause an exception if the rows arrive in different updates.

`emmin_time` can fail when `on_nan` is `POISON` and a [NaN](../../query-language/types/NaNs.md) value comes before the first usable row in a group, or before the first usable row after a [`RESET`](./OperationControl.md#bad-data-behaviors). Tick-based operations do not have this restriction.

## Examples

### Multiple EM Min operations, no groups

The following example performs an [`update_by`](./updateBy.md) on the `source` table using two `emmin_time` operations. To show how `decay_time` affects the output, the example uses 2 seconds for `EmMinX2sec` and 10 seconds for `EmMinX10sec`. No grouping columns are given, so the EM Min covers all rows. The rows are one second apart, except for a 30-second gap before the sixth row.

```python order=result,source
from deephaven.updateby import emmin_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + (i < 5 ? i : i + 29) * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i == 0) ? -100 : -i",
    ]
)

result = source.update_by(
    ops=[
        emmin_time(ts_col="Timestamp", decay_time="PT00:00:02", cols="EmMinX2sec = X"),
        emmin_time(ts_col="Timestamp", decay_time="PT00:00:10", cols="EmMinX10sec = X"),
    ]
)
```

When an `X` value is lower than the decayed previous EM Min, it becomes the new EM Min. Otherwise, the previous EM Min decays toward zero.

Both columns start at -100 and decay toward zero, more slowly in `EmMinX10sec` than in `EmMinX2sec`. The 30-second gap applies much more decay than the one-second steps before it. In the sixth row, the decayed value is closer to zero than `X` is, so `X` becomes the new EM Min in both columns.

### Multiple EM Min operations, one grouping column

The following example extends [Multiple EM Min operations, no groups](#multiple-em-min-operations-no-groups), which computes the EM Min of `X` with a `decay_time` of 2 seconds and 10 seconds. It passes `Letter` as the grouping column in the `by` argument, so `emmin_time` calculates the EM Min separately for each letter. Rows in each group are two seconds apart, except across the gap, so most rows apply two seconds of decay.

```python order=result,source
from deephaven.updateby import emmin_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-05-01T00:00:00 ET' + (i < 5 ? i : i + 29) * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i == 0) ? -100 : -i",
    ]
)

result = source.update_by(
    ops=[
        emmin_time(ts_col="Timestamp", decay_time="PT00:00:02", cols="EmMinX2sec = X"),
        emmin_time(ts_col="Timestamp", decay_time="PT00:00:10", cols="EmMinX10sec = X"),
    ],
    by=["Letter"],
)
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
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`ema_tick`](./ema-tick.md)
- [`emmin_tick`](./emmin-tick.md)
- [`OperationControl`](./OperationControl.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.emmin_time)
