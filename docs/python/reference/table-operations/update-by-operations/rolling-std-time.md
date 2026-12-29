---
title: rolling_std_time
---

`rolling_std_time` creates a rolling sample standard deviation for an [`update_by`](./updateBy.md) table operation. For each row, it calculates the sample standard deviation of the values in a window of rows. The window is a time range relative to the timestamp in the current row. For a tick-based window, use [`rolling_std_tick`](./rolling-std-tick.md).

To give recent rows more weight, use [`emstd_time`](./emstd-time.md).

The sample standard deviation is the square root of the [Bessel-corrected sample variance](https://en.wikipedia.org/wiki/Bessel%27s_correction), which divides by $n - 1$ instead of $n$, where $n$ is the number of non-null values in the window. The sample variance is an [unbiased estimator](https://en.wikipedia.org/wiki/Bias_of_an_estimator) of population variance under some conditions. However, the sample standard deviation is a biased estimator of population standard deviation.

## Syntax

```python syntax
rolling_std_time(
    ts_col: str,
    cols: str | Sequence[str],
    rev_time: int | str,
    fwd_time: int | str = 0,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="ts_col" type="str">

The name of the column containing timestamps. The column must be an [`Instant`](../../query-language/types/date-time.md#instant) column or a `long` column of nanosecond values. To use a `ZonedDateTime` column, first convert it to an [`Instant`](../../query-language/types/date-time.md#instant) column with [`toInstant`](../../query-language/query-library/auto-imported/time.md) in an [`update`](../select/update.md) call. Within each group, non-null timestamps must not decrease from one row to the next.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the rolling standard deviation for, as a string or a sequence of strings:

- `"StdX = X"` writes the rolling standard deviation of `X` to a new column, `StdX`.
- `"X"` replaces `X` with its rolling standard deviation.
- `None` or an empty sequence calculates the rolling standard deviation for every numeric and `char` column in the table except the grouping columns.

If the timestamp column is a `long` column, list the other columns explicitly. In that case, setting `cols` to `None` or an empty sequence, or using the timestamp column as an input, causes the operation to fail.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
<Param name="rev_time" type="int | str">

The look-behind window size, as an integer number of nanoseconds or a [duration](../../query-language/types/durations.md) string. A negative value starts the window after the current row's timestamp. See [Window bounds](#window-bounds).

A [duration](../../query-language/types/durations.md) string takes one of these forms, with an optional leading minus sign for a negative value:

- `"PThh:mm:ss.nnn"`, such as `"PT00:00:00.001"` for 1 millisecond.
- `"PnDTnHnMnS"`, such as `"PT5M"` for 5 minutes or `"P1DT2H"` for 1 day and 2 hours. `n` is a number, `D` is days, `H` is hours, `M` is minutes, and `S` is seconds. Omit the parts that are not needed.

</Param>
<Param name="fwd_time" optional type="int | str">

The look-ahead window size, in the same forms as `rev_time`. A negative value ends the window before the current row's timestamp. The default value is `0`, which ends the window at the current row's timestamp. See [Window bounds](#window-bounds).

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Window bounds

A window starts `rev_time` before the current row's timestamp and ends `fwd_time` after it. Both ends are inclusive. A negative value moves that end of the window to the other side of the current row's timestamp. The following table shows the time ranges that some windows cover:

| `rev_time` | `fwd_time` | Timestamps in the window                                                       |
| ---------- | ---------- | ------------------------------------------------------------------------------ |
| `0`        | `0`        | The current row's timestamp only                                               |
| `"PT10M"`  | `0`        | From 10 minutes before the current row's timestamp through that timestamp      |
| `0`        | `"PT10M"`  | From the current row's timestamp through 10 minutes after it                   |
| `"PT10M"`  | `"PT10M"`  | From 10 minutes before the current row's timestamp through 10 minutes after it |
| `"PT10M"`  | `"-PT5M"`  | From 10 minutes before the current row's timestamp through 5 minutes before it |
| `"-PT5M"`  | `"PT10M"`  | From 5 minutes after the current row's timestamp through 10 minutes after it   |

A window includes every row whose timestamp is in its range, including other rows with the same timestamp as the current row. The sum of `rev_time` and `fwd_time` cannot be negative.

When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, a window holds only rows from the current row's group.

## Null, NaN, and timestamp handling

[Null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values affect the rolling standard deviation as follows:

- **Null values**: Null values are skipped. The result is null when the window has no rows, or only null values.
- **One value**: A sample standard deviation needs at least two values. When the window has only one non-null value, the result is NaN, or null when the output column is `BigDecimal`.
- **NaN values**: The result is NaN for every row whose window contains a NaN value.
- **Equal or nearly equal values**: When the values in a window are equal, or differ by very little relative to their size, rounding can make the result NaN or inaccurate. When the output column is `BigDecimal`, rounding can cause the operation to fail instead.
- **Null timestamps**: The result is null for a row with a null timestamp. That row is not included in the windows of other rows.

## Examples

### Look-behind window

The following example calculates the rolling standard deviation of `X` with a window that starts 2 seconds before the current row's timestamp. `fwd_time` is not given, so the window ends at the current row's timestamp. The rows are one second apart, so a full window holds three rows.

```python order=result,source
from deephaven.updateby import rolling_std_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i * 7) % 10",
    ]
)

result = source.update_by(
    ops=rolling_std_time(ts_col="Timestamp", cols="StdX = X", rev_time="PT2S")
)
```

The first row is NaN because a standard deviation needs at least two values. The second row uses the only two values available.

### Windows before, after, and around the current row

The following example uses the same source table as [Look-behind window](#look-behind-window) and calculates the rolling standard deviation of `X` over three windows:

- `op_before`: from 4 seconds before the current row's timestamp through 1 second before it. The sizes are given in nanoseconds.
- `op_after`: from 1 second after the current row's timestamp through 4 seconds after it.
- `op_middle`: from 2 seconds before the current row's timestamp through 2 seconds after it.

```python order=result,source
from deephaven.updateby import rolling_std_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i * 7) % 10",
    ]
)

op_before = rolling_std_time(
    ts_col="Timestamp",
    cols="StdBefore = X",
    rev_time=4_000_000_000,
    fwd_time=-1_000_000_000,
)
op_after = rolling_std_time(
    ts_col="Timestamp", cols="StdAfter = X", rev_time="-PT1S", fwd_time="PT4S"
)
op_middle = rolling_std_time(
    ts_col="Timestamp", cols="StdMiddle = X", rev_time="PT2S", fwd_time="PT2S"
)

result = source.update_by(ops=[op_before, op_after, op_middle])
```

In the fifth row of `result`, where `X` is 8:

- `StdBefore` is approximately `3.16`, the sample standard deviation of 0, 7, 4, and 1.
- `StdAfter` is approximately `2.89`, the sample standard deviation of 5, 2, 9, and 6.
- `StdMiddle` is approximately `2.74`, the sample standard deviation of 4, 1, 8, 5, and 2.

The first row has no rows before it, so `StdBefore` is null there. The last row has no rows after it, so `StdAfter` is null there. A window with only one value gives NaN.

### Windows within groups

The following example extends [Windows before, after, and around the current row](#windows-before-after-and-around-the-current-row). It passes `Letter` as the grouping column in the `by` argument, so each window holds only rows with the same letter as the current row. Rows in each group are two seconds apart, so each window holds fewer rows than in the previous example.

```python order=result,source
from deephaven.updateby import rolling_std_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = (i * 7) % 10",
    ]
)

op_before = rolling_std_time(
    ts_col="Timestamp",
    cols="StdBefore = X",
    rev_time=4_000_000_000,
    fwd_time=-1_000_000_000,
)
op_after = rolling_std_time(
    ts_col="Timestamp", cols="StdAfter = X", rev_time="-PT1S", fwd_time="PT4S"
)
op_middle = rolling_std_time(
    ts_col="Timestamp", cols="StdMiddle = X", rev_time="PT2S", fwd_time="PT2S"
)

result = source.update_by(ops=[op_before, op_after, op_middle], by="Letter")
```

In the fifth row of `result`, where `X` is 8:

- `StdBefore` is approximately `2.83`, the sample standard deviation of 0 and 4.
- `StdAfter` is approximately `2.83`, the sample standard deviation of 2 and 6.
- `StdMiddle` is approximately `3.06`, the sample standard deviation of 4, 8, and 2.

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`rolling_std_tick`](./rolling-std-tick.md)
- [`emstd_time`](./emstd-time.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.rolling_std_time)
