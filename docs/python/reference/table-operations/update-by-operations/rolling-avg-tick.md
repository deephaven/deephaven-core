---
title: rolling_avg_tick
---

`rolling_avg_tick` creates a rolling simple moving average (SMA) for an [`update_by`](./updateBy.md) table operation. For each row, it averages the values in a window of rows, giving each value equal weight. The window is measured in ticks, which are rows. For a time-based window, use [`rolling_avg_time`](./rolling-avg-time.md).

To give recent rows more weight, use [`ema_tick`](./ema-tick.md). To take the weights from another column, use [`rolling_wavg_tick`](./rolling-wavg-tick.md).

The formula for the SMA of the values in a window is:

$SMA = \frac{\sum_{i=1}^{n}x_i}{n}$

Where:

- $n$ is the number of non-null values in the window. It can be lower than the window size.
- $x_i$ is the $i$-th non-null value in the window.

## Syntax

```python syntax
rolling_avg_tick(
    cols: str | Sequence[str],
    rev_ticks: int,
    fwd_ticks: int = 0,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the rolling average for, as a string or a sequence of strings:

- `"AvgX = X"` writes the rolling average of `X` to a new column, `AvgX`.
- `"X"` replaces `X` with its rolling average.
- `None` or an empty sequence calculates the rolling average for every numeric, `char`, and Boolean column in the table except the grouping columns.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
<Param name="rev_ticks" type="int">

The look-behind window size, in ticks (rows). The current row is included, so `3` covers the current row and the two rows before it. A negative value starts the window after the current row. See [Window bounds](#window-bounds).

</Param>
<Param name="fwd_ticks" optional type="int">

The look-ahead window size, in ticks (rows). The current row is not included, so `3` covers the three rows after it. A negative value ends the window before the current row. The default value is `0`, which ends the window at the current row. See [Window bounds](#window-bounds).

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Window bounds

The current row counts toward `rev_ticks` and not toward `fwd_ticks`. A negative value moves that end of the window to the other side of the current row. The following table shows the rows that some windows cover:

| `rev_ticks` | `fwd_ticks` | Rows in the window                                                           |
| ----------- | ----------- | ---------------------------------------------------------------------------- |
| `1`         | `0`         | The current row only                                                         |
| `10`        | `0`         | The 9 rows before the current row, and the current row                       |
| `0`         | `10`        | The 10 rows after the current row                                            |
| `10`        | `10`        | The 9 rows before the current row, the current row, and the 10 rows after it |
| `10`        | `-5`        | 5 rows: from 9 rows before the current row through 5 rows before it          |
| `11`        | `-1`        | 10 rows: from 10 rows before the current row through 1 row before it         |
| `-5`        | `10`        | 5 rows: from 6 rows after the current row through 10 rows after it           |

The sum of `rev_ticks` and `fwd_ticks` is the window size in rows. It must be at least 1.

When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, a window holds only rows from the current row's group, and ticks count rows within that group. Near the start or end of the table or group, a window holds only the rows that exist.

## Null and NaN handling

[Null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values affect the rolling average as follows:

- **Null values**: Null values are skipped and do not count toward the number of values. The result is null when the window has no rows, or only null values.
- **NaN values**: The result is NaN for every row whose window contains a NaN value.

## Examples

### Look-behind window

The following example calculates the rolling average of `X` with a window of three rows: the current row and the two rows before it. `fwd_ticks` is not given, so the window ends at the current row.

```python order=result,source
from deephaven.updateby import rolling_avg_tick
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(ops=rolling_avg_tick(cols="AvgX = X", rev_ticks=3))
```

The first two rows have fewer than two rows before them, so their averages use fewer values.

### Windows before, after, and around the current row

The following example uses the same source table as [Look-behind window](#look-behind-window) and calculates the rolling average of `X` over three windows:

- `op_before`: the two rows before the current row.
- `op_after`: the three rows after the current row.
- `op_middle`: the previous row, the current row, and the next row.

```python order=result,source
from deephaven.updateby import rolling_avg_tick
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

op_before = rolling_avg_tick(cols="AvgBefore = X", rev_ticks=3, fwd_ticks=-1)
op_after = rolling_avg_tick(cols="AvgAfter = X", rev_ticks=0, fwd_ticks=3)
op_middle = rolling_avg_tick(cols="AvgMiddle = X", rev_ticks=2, fwd_ticks=1)

result = source.update_by(ops=[op_before, op_after, op_middle])
```

In the fifth row of `result`, where `X` is 4:

- `AvgBefore` is `2.5`, the average of 2 and 3.
- `AvgAfter` is `6.0`, the average of 5, 6, and 7.
- `AvgMiddle` is `4.0`, the average of 3, 4, and 5.

The first row has no rows before it, so `AvgBefore` is null there. The last row has no rows after it, so `AvgAfter` is null there.

### Windows within groups

The following example extends [Windows before, after, and around the current row](#windows-before-after-and-around-the-current-row). It passes `Letter` as the grouping column in the `by` argument, so each window holds only rows with the same letter as the current row. Ticks count rows within each group. For example, the previous row in the same group is two rows earlier in the table.

```python order=result,source
from deephaven.updateby import rolling_avg_tick
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

op_before = rolling_avg_tick(cols="AvgBefore = X", rev_ticks=3, fwd_ticks=-1)
op_after = rolling_avg_tick(cols="AvgAfter = X", rev_ticks=0, fwd_ticks=3)
op_middle = rolling_avg_tick(cols="AvgMiddle = X", rev_ticks=2, fwd_ticks=1)

result = source.update_by(ops=[op_before, op_after, op_middle], by="Letter")
```

In the fifth row of `result`, where `X` is 4:

- `AvgBefore` is `1.0`, the average of 0 and 2.
- `AvgAfter` is `7.0`, the average of 6 and 8.
- `AvgMiddle` is `4.0`, the average of 2, 4, and 6.

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`rolling_avg_time`](./rolling-avg-time.md)
- [`ema_tick`](./ema-tick.md)
- [`rolling_wavg_tick`](./rolling-wavg-tick.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.rolling_avg_tick)
