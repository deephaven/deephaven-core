---
title: rolling_count_where_time
---

`rolling_count_where_time` creates a rolling count of the rows that pass a set of filters for an [`update_by`](./updateBy.md) table operation. For each row, it counts the matching rows in a window of rows. The window is a time range relative to the timestamp in the current row. For a tick-based window, use [`rolling_count_where_tick`](./rolling-count-where-tick.md).

To count the non-null values in a column, use [`rolling_count_time`](./rolling-count-time.md). To count matching rows over all rows so far instead of a fixed window, use [`cum_count_where`](./cum-count-where.md).

## Syntax

```python syntax
rolling_count_where_time(
    ts_col: str,
    col: str,
    filters: str | Filter | Sequence[str] | Sequence[Filter],
    rev_time: int | str,
    fwd_time: int | str = 0,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="ts_col" type="str">

The name of the column containing timestamps. The column must be an [`Instant`](../../query-language/types/date-time.md#instant) column or a `long` column of nanosecond values. To use a `ZonedDateTime` column, first convert it to an [`Instant`](../../query-language/types/date-time.md#instant) column with [`toInstant`](../../query-language/query-library/auto-imported/time.md) in an [`update`](../select/update.md) call. Within each group, non-null timestamps must not decrease from one row to the next.

</Param>
<Param name="col" type="str">

The name of the output column. The column has type `long` and holds the number of rows in the window that pass the filters.

</Param>
<Param name="filters" type="str | Filter | Sequence[str] | Sequence[Filter]">

One or more [filter](../../../how-to-guides/filters.md) condition expressions or [`Filter`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter) objects. A row is counted only if it passes every filter.

Filters have these restrictions:

- A filter cannot be refreshing, such as the filter that [`incremental_release`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release) creates. A refreshing filter can change which rows it matches between update cycles even when a row's data does not change.
- A filter cannot use the [special variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k`.
- A filter cannot use [column arrays](../../query-language/types/arrays.md#access-a-column-as-an-array) such as `X_[i-1]`.

[`update_by`](./updateBy.md) raises an error if a filter breaks any of these rules.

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

> [!TIP]
> Several filters count the same rows as one filter that joins the conditions with `&&`. For example, the two filters `["Number % 3 == 0", "Number % 5 == 0"]` and the single filter `"Number % 3 == 0 && Number % 5 == 0"` both count rows where `Number` is evenly divisible by both `3` and `5`.
>
> To count rows that match any of several conditions, combine the conditions with `||` in a single filter string. For example, `"Y < 20 || Y >= 80"` matches rows where `Y` is less than `20` or at least `80`.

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

Rows and windows are handled as follows:

- **Null and NaN values**: The filters decide whether a row with a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value is counted. For example, `isNull(X)` counts rows where `X` is null.
- **Windows with no rows**: The result is 0.
- **Null timestamps**: The result is null for a row with a null timestamp. That row is not included in the windows of other rows.

## Examples

### Rows that pass every filter

The following example counts the rows where `Y` is at least `20` and less than `90`. It gives the two conditions as separate filters, and counts over three windows:

- `op_before`: from 4 seconds before the current row's timestamp through 1 second before it. The sizes are given in nanoseconds.
- `op_after`: from 1 second after the current row's timestamp through 4 seconds after it.
- `op_middle`: from 2 seconds before the current row's timestamp through 2 seconds after it.

```python order=result,source
from deephaven.updateby import rolling_count_where_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
        "Y = (i * 37) % 100",
    ]
)

filters = ["Y >= 20", "Y < 90"]

op_before = rolling_count_where_time(
    ts_col="Timestamp",
    col="CountBefore",
    filters=filters,
    rev_time=4_000_000_000,
    fwd_time=-1_000_000_000,
)
op_after = rolling_count_where_time(
    ts_col="Timestamp",
    col="CountAfter",
    filters=filters,
    rev_time="-PT1S",
    fwd_time="PT4S",
)
op_middle = rolling_count_where_time(
    ts_col="Timestamp",
    col="CountMiddle",
    filters=filters,
    rev_time="PT2S",
    fwd_time="PT2S",
)

result = source.update_by(ops=[op_before, op_after, op_middle])
```

In the fifth row of `result`, where `Y` is 48:

- `CountBefore` is `2`. The window holds the `Y` values 0, 37, 74, and 11, and 37 and 74 pass the filters.
- `CountAfter` is `3`. The window holds the `Y` values 85, 22, 59, and 96, and 85, 22, and 59 pass the filters.
- `CountMiddle` is `4`. The window holds the `Y` values 74, 11, 48, 85, and 22, and 74, 48, 85, and 22 pass the filters.

The first row has no rows before it, so `CountBefore` is 0 there. The last row has no rows after it, so `CountAfter` is 0 there.

### Rows that pass either condition, one grouping column

The following example uses the same source table as [Rows that pass every filter](#rows-that-pass-every-filter). It counts the rows where `Y` is less than `20` or at least `80`, and passes `Letter` as the grouping column in the `by` argument. It uses a window from 4 seconds before the current row's timestamp through that timestamp. `fwd_time` is not given, so the window ends at the current row's timestamp. Rows in each group are two seconds apart, so a full window holds three rows.

```python order=result,source
from deephaven.updateby import rolling_count_where_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
        "Y = (i * 37) % 100",
    ]
)

filters = "Y < 20 || Y >= 80"

result = source.update_by(
    ops=rolling_count_where_time(
        ts_col="Timestamp", col="CountY", filters=filters, rev_time="PT4S"
    ),
    by="Letter",
)
```

In the fifth row of `result`, where `Y` is 48:

- `CountY` is `1`. The window holds the `Y` values 0, 74, and 48, and 0 passes the filter.

### Conditions on multiple columns, one grouping column

The following example uses the same groups and window as [Rows that pass either condition, one grouping column](#rows-that-pass-either-condition-one-grouping-column). Its filter uses both `X` and `Y`. A row is counted when `X` is at least `3` and `Y` is less than `20`, at least `80`, or a multiple of `11`.

```python order=result,source
from deephaven.updateby import rolling_count_where_time
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Timestamp = '2023-01-01T00:00:00 ET' + i * SECOND",
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i",
        "Y = (i * 37) % 100",
    ]
)

filters = "(Y < 20 || Y >= 80 || Y % 11 == 0) && X >= 3"

result = source.update_by(
    ops=rolling_count_where_time(
        ts_col="Timestamp", col="CountXY", filters=filters, rev_time="PT4S"
    ),
    by="Letter",
)
```

In the ninth row of `result`, `CountXY` is `2`. The window holds the `Y` values 48, 22, and 96. All three rows have an `X` value of at least 3, and 22 and 96 meet the conditions on `Y`.

## Related documentation

- [Time in Deephaven](../../../conceptual/time-in-deephaven.md)
- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [How to use filters](../../../how-to-guides/filters.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Time functions](../../query-language/query-library/auto-imported/time.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`rolling_count_where_tick`](./rolling-count-where-tick.md)
- [`rolling_count_time`](./rolling-count-time.md)
- [`cum_count_where`](./cum-count-where.md)
- [Arrays](../../query-language/types/arrays.md)
- [Date-time types](../../query-language/types/date-time.md)
- [Durations](../../query-language/types/durations.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`Filter` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter)
- [`incremental_release` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.rolling_count_where_time)
