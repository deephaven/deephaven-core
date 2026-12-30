---
title: rolling_group_time
---

`rolling_group_time` creates a rolling group for an [`update_by`](./updateBy.md) table operation. For each row, it collects the values in a window of rows into an [array](../../query-language/types/arrays.md). The window is a time range relative to the timestamp in the current row. For a tick-based window, use [`rolling_group_tick`](./rolling-group-tick.md).

To calculate a value from each window without storing the array, use [`rolling_formula_time`](./rolling-formula-time.md).

## Syntax

```python syntax
rolling_group_time(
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

The columns to calculate the rolling group for, as a string or a sequence of strings:

- `"GroupX = X"` writes the rolling group of `X` to a new column, `GroupX`.
- `"X"` replaces `X` with its rolling group.
- `None` or an empty sequence calculates the rolling group for every column in the table except the grouping columns. This includes the timestamp column.

Each output cell is an [array](../../query-language/types/arrays.md) of the input column's values, in row order.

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

Values and windows are handled as follows:

- **Null and NaN values**: [Null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are kept in the array.
- **Windows with no rows**: The result is an empty array.
- **Null timestamps**: The result is null for a row with a null timestamp. That row is not included in the windows of other rows.

## Examples

### Look-behind window

The following example calculates the rolling group of `X` with a window that starts 2 seconds before the current row's timestamp. `fwd_time` is not given, so the window ends at the current row's timestamp. The rows are one second apart, so a full window holds three rows.

```python order=result,source
from deephaven.updateby import rolling_group_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
    ]
)

result = source.update_by(
    ops=rolling_group_time(ts_col="Timestamp", cols="GroupX = X", rev_time="PT2S")
)
```

The first two rows have fewer than two rows before them, so their arrays are shorter.

### Windows before, after, and around the current row

The following example uses the same source table as [Look-behind window](#look-behind-window) and calculates the rolling group of `X` over three windows:

- `op_before`: from 4 seconds before the current row's timestamp through 1 second before it. The sizes are given in nanoseconds.
- `op_after`: from 1 second after the current row's timestamp through 4 seconds after it.
- `op_middle`: from 2 seconds before the current row's timestamp through 2 seconds after it.

```python order=result,source
from deephaven.updateby import rolling_group_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
    ]
)

op_before = rolling_group_time(
    ts_col="Timestamp",
    cols="GroupBefore = X",
    rev_time=4_000_000_000,
    fwd_time=-1_000_000_000,
)
op_after = rolling_group_time(
    ts_col="Timestamp", cols="GroupAfter = X", rev_time="-PT1S", fwd_time="PT4S"
)
op_middle = rolling_group_time(
    ts_col="Timestamp", cols="GroupMiddle = X", rev_time="PT2S", fwd_time="PT2S"
)

result = source.update_by(ops=[op_before, op_after, op_middle])
```

In the fifth row of `result`, where `X` is 4:

- `GroupBefore` is `[0, 1, 2, 3]`.
- `GroupAfter` is `[5, 6, 7, 8]`.
- `GroupMiddle` is `[2, 3, 4, 5, 6]`.

The first row has no rows before it, so `GroupBefore` is an empty array there. The last row has no rows after it, so `GroupAfter` is an empty array there.

### Windows within groups

The following example extends [Windows before, after, and around the current row](#windows-before-after-and-around-the-current-row). It passes `Letter` as the grouping column in the `by` argument, so each window holds only rows with the same letter as the current row. Rows in each group are two seconds apart, so each window holds fewer rows than in the previous example.

```python order=result,source
from deephaven.updateby import rolling_group_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
    ]
)

op_before = rolling_group_time(
    ts_col="Timestamp",
    cols="GroupBefore = X",
    rev_time=4_000_000_000,
    fwd_time=-1_000_000_000,
)
op_after = rolling_group_time(
    ts_col="Timestamp", cols="GroupAfter = X", rev_time="-PT1S", fwd_time="PT4S"
)
op_middle = rolling_group_time(
    ts_col="Timestamp", cols="GroupMiddle = X", rev_time="PT2S", fwd_time="PT2S"
)

result = source.update_by(ops=[op_before, op_after, op_middle], by="Letter")
```

In the fifth row of `result`, where `X` is 4:

- `GroupBefore` is `[0, 2]`.
- `GroupAfter` is `[6, 8]`.
- `GroupMiddle` is `[2, 4, 6]`.

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [How to work with arrays](../../../how-to-guides/work-with-arrays.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`rolling_group_tick`](./rolling-group-tick.md)
- [`rolling_formula_time`](./rolling-formula-time.md)
- [Arrays](../../query-language/types/arrays.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.rolling_group_time)
