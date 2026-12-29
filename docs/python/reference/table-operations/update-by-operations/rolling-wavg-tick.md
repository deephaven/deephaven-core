---
title: rolling_wavg_tick
---

`rolling_wavg_tick` creates a rolling weighted average for an [`update_by`](./updateBy.md) table operation. For each row, it averages the values in a window of rows, using weights from another column. The window is measured in ticks, which are rows. For a time-based window, use [`rolling_wavg_time`](./rolling-wavg-time.md).

To give every value the same weight, use [`rolling_avg_tick`](./rolling-avg-tick.md).

The formula for the weighted average of the values in a window is:

$\bar{x} = \frac{\sum_{i=1}^{n}w_i*x_i}{\sum_{i=1}^{n}w_i}$

Where:

- $n$ is the number of rows in the window where both the value and the weight are non-null.
- $x_i$ is the value in the $i$-th of those rows.
- $w_i$ is the weight in the $i$-th of those rows.

## Syntax

```python syntax
rolling_wavg_tick(
    wcol: str,
    cols: str | Sequence[str],
    rev_ticks: int,
    fwd_ticks: int = 0,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="wcol" type="str">

The name of the column containing the weights. The column must be a numeric or `char` column.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the rolling weighted average for, as a string or a sequence of strings:

- `"WAvgX = X"` writes the rolling weighted average of `X` to a new column, `WAvgX`.
- `"X"` replaces `X` with its rolling weighted average.
- `None` or an empty sequence calculates the rolling weighted average for every numeric and `char` column in the table, including the weight column, except the grouping columns.

Boolean columns are not supported.

Output columns are `double`, or `BigDecimal` when the input or the weight is `BigDecimal` or `BigInteger`.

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

[Null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values affect the rolling weighted average as follows:

- **Null values**: A row with a null value or a null weight is skipped. The result is null when the window has no other rows.
- **Weights that add up to 0**: When every weight in the window is 0, the result is NaN. When positive and negative weights cancel out, the result is positive or negative infinity, or NaN if the weighted values also add up to 0. When the output column is `BigDecimal`, the result is null for integer weights, and the operation can fail for other weights.
- **NaN values**: The result is NaN for every window that contains a NaN value or weight in a row that is not skipped. When the output column is `BigDecimal`, a NaN value or weight causes the operation to fail.

## Examples

### Look-behind window

The following example calculates the rolling weighted average of `X` with a window of three rows: the current row and the two rows before it. `fwd_ticks` is not given, so the window ends at the current row. The weights come from the `Weight` column.

```python order=result,source
from deephaven.updateby import rolling_wavg_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = (i * 7) % 10", "Weight = i % 3 + 1"]
)

result = source.update_by(
    ops=rolling_wavg_tick(wcol="Weight", cols="WAvgX = X", rev_ticks=3)
)
```

The first two rows have fewer than two rows before them, so their averages use fewer values.

### Windows before, after, and around the current row

The following example uses the same source table as [Look-behind window](#look-behind-window) and calculates the rolling weighted average of `X` over three windows:

- `op_before`: the two rows before the current row.
- `op_after`: the three rows after the current row.
- `op_middle`: the previous row, the current row, and the next row.

```python order=result,source
from deephaven.updateby import rolling_wavg_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = (i * 7) % 10", "Weight = i % 3 + 1"]
)

op_before = rolling_wavg_tick(
    wcol="Weight", cols="WAvgBefore = X", rev_ticks=3, fwd_ticks=-1
)
op_after = rolling_wavg_tick(
    wcol="Weight", cols="WAvgAfter = X", rev_ticks=0, fwd_ticks=3
)
op_middle = rolling_wavg_tick(
    wcol="Weight", cols="WAvgMiddle = X", rev_ticks=2, fwd_ticks=1
)

result = source.update_by(ops=[op_before, op_after, op_middle])
```

In the fifth row of `result`, where `X` is 8:

- `WAvgBefore` is `3.25`, the weighted average of 4 (weight 3) and 1 (weight 1).
- `WAvgAfter` is approximately `5.83`, the weighted average of 5 (weight 3), 2 (weight 1), and 9 (weight 2).
- `WAvgMiddle` is approximately `5.33`, the weighted average of 1 (weight 1), 8 (weight 2), and 5 (weight 3).

The first row has no rows before it, so `WAvgBefore` is null there. The last row has no rows after it, so `WAvgAfter` is null there.

### Windows within groups

The following example extends [Windows before, after, and around the current row](#windows-before-after-and-around-the-current-row). It passes `Letter` as the grouping column in the `by` argument, so each window holds only rows with the same letter as the current row. Ticks count rows within each group. For example, the previous row in the same group is two rows earlier in the table.

```python order=result,source
from deephaven.updateby import rolling_wavg_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = (i * 7) % 10", "Weight = i % 3 + 1"]
)

op_before = rolling_wavg_tick(
    wcol="Weight", cols="WAvgBefore = X", rev_ticks=3, fwd_ticks=-1
)
op_after = rolling_wavg_tick(
    wcol="Weight", cols="WAvgAfter = X", rev_ticks=0, fwd_ticks=3
)
op_middle = rolling_wavg_tick(
    wcol="Weight", cols="WAvgMiddle = X", rev_ticks=2, fwd_ticks=1
)

result = source.update_by(ops=[op_before, op_after, op_middle], by="Letter")
```

In the fifth row of `result`, where `X` is 8:

- `WAvgBefore` is `3.0`, the weighted average of 0 (weight 1) and 4 (weight 3).
- `WAvgAfter` is `5.0`, the weighted average of 2 (weight 1) and 6 (weight 3).
- `WAvgMiddle` is `5.0`, the weighted average of 4 (weight 3), 8 (weight 2), and 2 (weight 1).

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`rolling_wavg_time`](./rolling-wavg-time.md)
- [`rolling_avg_tick`](./rolling-avg-tick.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.rolling_wavg_tick)
