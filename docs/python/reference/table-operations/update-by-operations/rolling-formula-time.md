---
title: rolling_formula_time
---

`rolling_formula_time` creates a rolling calculation from a user-defined [formula](../../../how-to-guides/formulas.md) for an [`update_by`](./updateBy.md) table operation. For each row, it applies a formula to the values in a window of rows. The window is a time range relative to the timestamp in the current row. For a tick-based window, use [`rolling_formula_tick`](./rolling-formula-tick.md).

For common calculations, Deephaven has dedicated operations, such as [`rolling_sum_time`](./rolling-sum-time.md) and [`rolling_avg_time`](./rolling-avg-time.md). To keep the values in each window as an array, use [`rolling_group_time`](./rolling-group-time.md).

There are two ways to call it:

- **Named columns**: The formula names its output column and its input columns, as in `formula="Total = sum(Price * Size)"`. This is the preferred form.
- **Placeholder**: The formula uses the placeholder in `formula_param` for its input, and `cols` lists the columns to apply it to, as in `formula="sum(x * x)", formula_param="x", cols="Out = Price"`. This form is deprecated.

## Syntax

```python syntax
rolling_formula_time(
    ts_col: str,
    formula: str,
    formula_param: str | None = None,
    cols: str | Sequence[str] | None = None,
    rev_time: int | str = 0,
    fwd_time: int | str = 0,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="ts_col" type="str">

The name of the column containing timestamps. The column must be an [`Instant`](../../query-language/types/date-time.md#instant) column or a `long` column of nanosecond values. To use a `ZonedDateTime` column, first convert it to an [`Instant`](../../query-language/types/date-time.md#instant) column with [`toInstant`](../../query-language/query-library/auto-imported/time.md) in an [`update`](../select/update.md) call. Within each group, non-null timestamps must not decrease from one row to the next.

</Param>
<Param name="formula" type="str">

The formula to apply to each window. When `formula_param` is not given, the formula must name its output column, as in `"Total = sum(Price * Size)"`.

A formula can use:

- Input columns. Each one is an [array](../../query-language/types/arrays.md) of the values in the window. `Instant` input columns are not supported. Boolean input columns are supported only when `formula_param` is given.
- Grouping columns, when `formula_param` is not given. A grouping column is a column that the `by` argument of [`update_by`](./updateBy.md#parameters) names. Every row in a group has the same value, so the formula receives a single value, not an array.
- [Built-in functions](../../query-language/query-library/auto-imported/index.md) such as `sum`, `avg`, `min`, and `max`.
- Arithmetic operators such as `+`, `-`, `*`, and `/`.
- User-defined [Python functions](../../../how-to-guides/python-functions.md).

A formula cannot use the [special variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k`, or [column arrays](../../query-language/types/arrays.md#access-a-column-as-an-array) such as `Price_`.

</Param>
<Param name="formula_param" optional type="str | None">

The name that stands for the input column in `formula`. For example, if `formula` is `"sum(x * x)"`, then `formula_param` is `"x"`. The default value is `None`, which means that `formula` names its own columns. Use of this parameter is deprecated.

</Param>
<Param name="cols" optional type="str | Sequence[str] | None">

The columns to apply the formula to, as a string or a sequence of strings. Used only with `formula_param`, and ignored otherwise:

- `"Out = X"` applies the formula to `X` and writes the result to a new column, `Out`.
- `"X"` replaces `X` with the result.
- An empty sequence or `None`, the default value, applies the formula to every column in the table except the timestamp column and the grouping columns. If one of those columns is an `Instant` column, or has a type that the formula does not support, list the other columns explicitly.

Do not list the timestamp column. It is ignored as an input in this form, and its output column is not created. If it is the only column listed, the operation fails.

</Param>
<Param name="rev_time" optional type="int | str">

The look-behind window size, as an integer number of nanoseconds or a [duration](../../query-language/types/durations.md) string. A negative value starts the window after the current row's timestamp. The default value is `0`, which starts the window at the current row's timestamp. See [Window bounds](#window-bounds).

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

- **Null and NaN values**: [Null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are passed to the formula, and the functions in the formula decide how to handle them. For example, `sum` skips null values.
- **Windows with no rows**: The formula receives empty arrays. For example, `count(X)` returns 0 and `sum(X)` returns null.
- **Null timestamps**: The result is null for a row with a null timestamp. That row is not included in the windows of other rows.

## Examples

### Formula with one input column

The following example calculates the sum of squared prices for each ticker. It uses a window from 4 seconds before the current row's timestamp through that timestamp. Rows with the same ticker are two seconds apart, so a full window holds three rows.

```python order=result,source
from deephaven.updateby import rolling_formula_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T09:30:00 ET' + i * SECOND",
        "Ticker = (i % 2 == 0) ? `NVDA` : `GOOG`",
        "Price = 100.0 + (i * 37) % 50",
        "Size = i % 3 + 1",
    ]
)

result = source.update_by(
    ops=rolling_formula_time(
        ts_col="Timestamp",
        formula="SumPriceSquared = sum(Price * Price)",
        rev_time="PT4S",
    ),
    by="Ticker",
)
```

In the fifth row of `result`, the window holds the prices 100.0, 124.0, and 148.0, so `SumPriceSquared` is `47280.0`.

### Formula with multiple input columns

The following example uses the same source table and window as [Formula with one input column](#formula-with-one-input-column). Its formula uses both `Price` and `Size` to calculate a rolling volume-weighted average price (VWAP) for each ticker.

```python order=result,source
from deephaven.updateby import rolling_formula_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T09:30:00 ET' + i * SECOND",
        "Ticker = (i % 2 == 0) ? `NVDA` : `GOOG`",
        "Price = 100.0 + (i * 37) % 50",
        "Size = i % 3 + 1",
    ]
)

result = source.update_by(
    ops=rolling_formula_time(
        ts_col="Timestamp",
        formula="Vwap = sum(Price * Size) / sum(Size)",
        rev_time="PT4S",
    ),
    by="Ticker",
)
```

In the fifth row of `result`, the window holds the prices 100.0, 124.0, and 148.0 with sizes 1, 3, and 2, so `Vwap` is `128.0`.

### Formula with a grouping column

The following example uses the same source table and window as [Formula with one input column](#formula-with-one-input-column). Its formula uses `Ticker`, which is the grouping column in the `by` argument. `Ticker` is a single string in the formula, and `Price` is an array.

```python order=result,source
from deephaven.updateby import rolling_formula_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T09:30:00 ET' + i * SECOND",
        "Ticker = (i % 2 == 0) ? `NVDA` : `GOOG`",
        "Price = 100.0 + (i * 37) % 50",
        "Size = i % 3 + 1",
    ]
)

result = source.update_by(
    ops=rolling_formula_time(
        ts_col="Timestamp",
        formula="Summary = Ticker + `: ` + max(Price)",
        rev_time="PT4S",
    ),
    by="Ticker",
)
```

In the fifth row of `result`, `Summary` is `NVDA: 148.0`.

### Formula with a placeholder

The following example uses the deprecated placeholder form to apply one formula to two columns. `formula_param="x"` names the placeholder `x`, which stands for `Price` in one calculation and for `Size` in the other. The source table and window are the same as in [Formula with one input column](#formula-with-one-input-column).

```python order=result,source
from deephaven.updateby import rolling_formula_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T09:30:00 ET' + i * SECOND",
        "Ticker = (i % 2 == 0) ? `NVDA` : `GOOG`",
        "Price = 100.0 + (i * 37) % 50",
        "Size = i % 3 + 1",
    ]
)

result = source.update_by(
    ops=rolling_formula_time(
        ts_col="Timestamp",
        formula="sum(x * x)",
        formula_param="x",
        cols=["SumPriceSquared = Price", "SumSizeSquared = Size"],
        rev_time="PT4S",
    ),
    by="Ticker",
)
```

`SumPriceSquared` has the same values as in [Formula with one input column](#formula-with-one-input-column).

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [How to use formulas](../../../how-to-guides/formulas.md)
- [How to work with arrays](../../../how-to-guides/work-with-arrays.md)
- [How to use Python functions in query strings](../../../how-to-guides/python-functions.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Built-in functions](../../query-language/query-library/auto-imported/index.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`rolling_formula_tick`](./rolling-formula-tick.md)
- [`rolling_sum_time`](./rolling-sum-time.md)
- [`rolling_avg_time`](./rolling-avg-time.md)
- [`rolling_group_time`](./rolling-group-time.md)
- [Arrays](../../query-language/types/arrays.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.rolling_formula_time)
