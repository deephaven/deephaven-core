---
title: rolling_count_where_tick
---

`rolling_count_where_tick` creates a rolling count of the rows that pass a set of filters for an [`update_by`](./updateBy.md) table operation. For each row, it counts the matching rows in a window of rows. The window is measured in ticks, which are rows. For a time-based window, use [`rolling_count_where_time`](./rolling-count-where-time.md).

To count the non-null values in a column, use [`rolling_count_tick`](./rolling-count-tick.md). To count matching rows over all rows so far instead of a fixed window, use [`cum_count_where`](./cum-count-where.md).

## Syntax

```python syntax
rolling_count_where_tick(
    col: str,
    filters: str | Filter | Sequence[str] | Sequence[Filter],
    rev_ticks: int,
    fwd_ticks: int = 0,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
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
<Param name="rev_ticks" type="int">

The look-behind window size, in ticks (rows). The current row is included, so `3` covers the current row and the two rows before it. A negative value starts the window after the current row. See [Window bounds](#window-bounds).

</Param>
<Param name="fwd_ticks" optional type="int">

The look-ahead window size, in ticks (rows). The current row is not included, so `3` covers the three rows after it. A negative value ends the window before the current row. The default value is `0`, which ends the window at the current row. See [Window bounds](#window-bounds).

</Param>
</ParamTable>

> [!TIP]
> Several filters count the same rows as one filter that joins the conditions with `&&`. For example, the two filters `["Number % 3 == 0", "Number % 5 == 0"]` and the single filter `"Number % 3 == 0 && Number % 5 == 0"` both count rows where `Number` is evenly divisible by both `3` and `5`.
>
> To count rows that match any of several conditions, combine the conditions with `||` in a single filter string. For example, `"Y < 20 || Y >= 80"` matches rows where `Y` is less than `20` or at least `80`.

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

Rows and windows are handled as follows:

- **Null and NaN values**: The filters decide whether a row with a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value is counted. For example, `isNull(X)` counts rows where `X` is null.
- **Windows with no rows**: The result is 0.

## Examples

### Rows that pass every filter

The following example counts the rows where `Y` is at least `20` and less than `90`. It gives the two conditions as separate filters, and counts over three windows:

- `op_before`: the two rows before the current row.
- `op_after`: the three rows after the current row.
- `op_middle`: the previous row, the current row, and the next row.

```python order=result,source
from deephaven.updateby import rolling_count_where_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = (i * 37) % 100"]
)

filters = ["Y >= 20", "Y < 90"]

op_before = rolling_count_where_tick(
    col="CountBefore", filters=filters, rev_ticks=3, fwd_ticks=-1
)
op_after = rolling_count_where_tick(
    col="CountAfter", filters=filters, rev_ticks=0, fwd_ticks=3
)
op_middle = rolling_count_where_tick(
    col="CountMiddle", filters=filters, rev_ticks=2, fwd_ticks=1
)

result = source.update_by(ops=[op_before, op_after, op_middle])
```

In the fifth row of `result`, where `Y` is 48:

- `CountBefore` is `1`. The window holds the `Y` values 74 and 11, and 74 passes the filters.
- `CountAfter` is `3`. The window holds the `Y` values 85, 22, and 59, and all of them pass the filters.
- `CountMiddle` is `2`. The window holds the `Y` values 11, 48, and 85, and 48 and 85 pass the filters.

The first row has no rows before it, so `CountBefore` is 0 there. The last row has no rows after it, so `CountAfter` is 0 there.

### Rows that pass either condition, one grouping column

The following example uses the same source table as [Rows that pass every filter](#rows-that-pass-every-filter). It counts the rows where `Y` is less than `20` or at least `80`, and passes `Letter` as the grouping column in the `by` argument. It uses a window of three rows: the current row and the two rows before it in the same group. `fwd_ticks` is not given, so the window ends at the current row.

```python order=result,source
from deephaven.updateby import rolling_count_where_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = (i * 37) % 100"]
)

filters = "Y < 20 || Y >= 80"

result = source.update_by(
    ops=rolling_count_where_tick(col="CountY", filters=filters, rev_ticks=3),
    by="Letter",
)
```

In the fifth row of `result`, where `Y` is 48:

- `CountY` is `1`. The window holds the `Y` values 0, 74, and 48, and 0 passes the filter.

### Conditions on multiple columns, one grouping column

The following example uses the same groups and window as [Rows that pass either condition, one grouping column](#rows-that-pass-either-condition-one-grouping-column). Its filter uses both `X` and `Y`. A row is counted when `X` is at least `3` and `Y` is less than `20`, at least `80`, or a multiple of `11`.

```python order=result,source
from deephaven.updateby import rolling_count_where_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = (i * 37) % 100"]
)

filters = "(Y < 20 || Y >= 80 || Y % 11 == 0) && X >= 3"

result = source.update_by(
    ops=rolling_count_where_tick(col="CountXY", filters=filters, rev_ticks=3),
    by="Letter",
)
```

In the ninth row of `result`, `CountXY` is `2`. The window holds the `Y` values 48, 22, and 96. All three rows have an `X` value of at least 3, and 22 and 96 meet the conditions on `Y`.

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [How to use filters](../../../how-to-guides/filters.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`rolling_count_where_time`](./rolling-count-where-time.md)
- [`rolling_count_tick`](./rolling-count-tick.md)
- [`cum_count_where`](./cum-count-where.md)
- [Arrays](../../query-language/types/arrays.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`Filter` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter)
- [`incremental_release` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.rolling_count_where_tick)
