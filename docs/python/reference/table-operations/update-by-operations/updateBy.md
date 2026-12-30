---
title: update_by
---

`update_by` performs one or more [`UpdateByOperations`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.UpdateByOperation) on columns of a source table to compute cumulative, rolling-window, exponentially weighted, and other row-by-row results. An [`UpdateByOperation`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.UpdateByOperation) is a single calculation, such as [`cum_sum`](./cum-sum.md), [`rolling_avg_tick`](./rolling-avg-tick.md), or [`ema_tick`](./ema-tick.md). Unlike [`agg_by`](../group-and-aggregate/aggBy.md), which returns one row per group, `update_by` keeps every source row and adds columns.

The `by` argument takes zero or more key columns, also called grouping columns or group-by columns. Without key columns, each operation runs over all rows of the table. With key columns, each operation runs separately on each group of rows that share the same key values.

Most operations fall into three families, and two stand alone:

- **Cumulative** operations use all rows from the start of the table or group up to and including the current row.
- **Rolling** operations use a window of rows relative to the current row. The rolling `_tick` operations size the window by a number of rows, and the rolling `_time` operations size it by a duration on a timestamp column.
- **Exponential moving** operations apply a decay factor to earlier rows that compounds with distance from the current row, so a row's influence depends on how far back it is. Their `_tick` forms set the decay in rows, and their `_time` forms set it as a duration on a timestamp column.
- **Delta**: [`delta`](./delta.md) computes the difference between each row's value and the previous row's value.
- **Forward fill**: [`forward_fill`](./forward-fill.md) replaces null values with the most recent non-null value.

When rows in a [ticking](../../../conceptual/table-types.md#standard-streaming-tables) source table are added, modified, or removed, `update_by` updates its output incrementally. Which rows it recomputes depends on the operation:

- Rolling operations recompute the rows whose windows include the change.
- All other operations recompute the changed row and every later row in the table or group.

On a [blink table](../../../conceptual/table-types.md#specialization-3-blink), `update_by` with key columns raises an error. Without key columns, it sees only the rows in the current update cycle, so a cumulative operation such as [`cum_sum`](./cum-sum.md) starts over each cycle.

## Syntax

```python syntax
update_by(
    ops: UpdateByOperation | Sequence[UpdateByOperation],
    by: str | Sequence[str] | None = None,
) -> Table
```

## Parameters

<ParamTable>
<Param name="ops" type="UpdateByOperation | Sequence[UpdateByOperation]">

A single [`UpdateByOperation`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.UpdateByOperation) or a sequence of them, such as a list. The following [`UpdateByOperations`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.UpdateByOperation) are available:

- [`cum_count_where`](./cum-count-where.md)
- [`cum_max`](./cum-max.md)
- [`cum_min`](./cum-min.md)
- [`cum_prod`](./cum-prod.md)
- [`cum_sum`](./cum-sum.md)
- [`delta`](./delta.md)
- [`ema_tick`](./ema-tick.md)
- [`ema_time`](./ema-time.md)
- [`emmax_tick`](./emmax-tick.md)
- [`emmax_time`](./emmax-time.md)
- [`emmin_tick`](./emmin-tick.md)
- [`emmin_time`](./emmin-time.md)
- [`ems_tick`](./ems-tick.md)
- [`ems_time`](./ems-time.md)
- [`emstd_tick`](./emstd-tick.md)
- [`emstd_time`](./emstd-time.md)
- [`forward_fill`](./forward-fill.md)
- [`rolling_avg_tick`](./rolling-avg-tick.md)
- [`rolling_avg_time`](./rolling-avg-time.md)
- [`rolling_count_tick`](./rolling-count-tick.md)
- [`rolling_count_time`](./rolling-count-time.md)
- [`rolling_count_where_tick`](./rolling-count-where-tick.md)
- [`rolling_count_where_time`](./rolling-count-where-time.md)
- [`rolling_formula_tick`](./rolling-formula-tick.md)
- [`rolling_formula_time`](./rolling-formula-time.md)
- [`rolling_group_tick`](./rolling-group-tick.md)
- [`rolling_group_time`](./rolling-group-time.md)
- [`rolling_max_tick`](./rolling-max-tick.md)
- [`rolling_max_time`](./rolling-max-time.md)
- [`rolling_min_tick`](./rolling-min-tick.md)
- [`rolling_min_time`](./rolling-min-time.md)
- [`rolling_prod_tick`](./rolling-prod-tick.md)
- [`rolling_prod_time`](./rolling-prod-time.md)
- [`rolling_std_tick`](./rolling-std-tick.md)
- [`rolling_std_time`](./rolling-std-time.md)
- [`rolling_sum_tick`](./rolling-sum-tick.md)
- [`rolling_sum_time`](./rolling-sum-time.md)
- [`rolling_wavg_tick`](./rolling-wavg-tick.md)
- [`rolling_wavg_time`](./rolling-wavg-time.md)

Some operations, such as [`ema_tick`](./ema-tick.md), accept an [`OperationControl`](./OperationControl.md) that sets how they handle bad data, for example null or NaN values. [`delta`](./delta.md) instead accepts a [`DeltaControl`](./DeltaControl.md) that sets how it handles null values.

</Param>
<Param name="by" type="str | Sequence[str] | None" optional>

Zero or more key columns that group rows of the table. The default is `None`. With no key columns, the operations run over all rows of the table.

</Param>
</ParamTable>

## Returns

A new table with the same rows as the source table. It contains every source column plus the output columns of the specified operations. An output column with the same name as a source column replaces it.

## Examples

The following example creates a `source` table with one column, `X`, and applies `update_by` with [`cum_sum`](./cum-sum.md) and no key columns. `SumX` holds the cumulative sum of `X` over all rows of the table.

```python order=source,result
from deephaven.updateby import cum_sum
from deephaven import empty_table

source = empty_table(10).update(["X = i"])

result = source.update_by(ops=cum_sum(cols=["SumX = X"]))
```

The following example creates a `source` table with two columns, `Letter` and `X`. `Letter` is `A` when `X` is even, and `B` when odd. The query applies `update_by` to `source` with [`cum_sum`](./cum-sum.md) and passes `Letter` as the `by` argument, so each letter has its own cumulative sum. The `result` table has a new column, `SumX`, that holds the cumulative sum of `X` within each `Letter` group.

```python order=source,result
from deephaven.updateby import cum_sum
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(ops=cum_sum(cols=["SumX = X"]), by=["Letter"])
```

The following example uses the `Letter` and `X` source data from the previous example and computes a tick-based rolling sum with [`rolling_sum_tick`](./rolling-sum-tick.md) in each `Letter` group. `rev_ticks` counts the current row, so `rev_ticks=3` covers the current row and the two previous rows, and `fwd_ticks=2` adds the two following rows. Each `RollingSumX` value is the sum of that five-row window. Rows near the start or end of a group have fewer neighbors, so their sums cover fewer rows.

```python order=source,result
from deephaven.updateby import rolling_sum_tick
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(
    ops=rolling_sum_tick(cols=["RollingSumX = X"], rev_ticks=3, fwd_ticks=2),
    by=["Letter"],
)
```

The following example adds a second data column, `Y`, to the `Letter` and `X` source table from the grouped cumulative sum example. The [`cum_sum`](./cum-sum.md) operation then receives two columns, so it calculates the cumulative sums of both `X` and `Y`.

```python order=source,result
from deephaven.updateby import cum_sum
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = randomInt(0, 10)"]
)

result = source.update_by(ops=cum_sum(cols=["SumX = X", "SumY = Y"]), by=["Letter"])
```

The following example reuses the `Letter`, `X`, and `Y` source data from the previous example, and performs two separate [`UpdateByOperations`](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.UpdateByOperation) in one call. The first applies [`cum_sum`](./cum-sum.md) to `X`. The second applies a tick-based rolling sum to `Y` with [`rolling_sum_tick`](./rolling-sum-tick.md), over a window of the previous row, the current row, and the next row in the same `Letter` group.

```python order=source,result
from deephaven.updateby import cum_sum, rolling_sum_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = randomInt(0, 10)"]
)

result = source.update_by(
    ops=[
        cum_sum(cols=["SumX = X"]),
        rolling_sum_tick(cols=["RollingSumY = Y"], rev_ticks=2, fwd_ticks=1),
    ],
    by=["Letter"],
)
```

The following example reuses the [`cum_sum`](./cum-sum.md) on `X` and the [`rolling_sum_tick`](./rolling-sum-tick.md) on `Y` from the previous example, and adds a second key column, `Truth`, which contains boolean values. Each unique combination of `Letter` and `Truth` values defines a group.

```python order=source,result
from deephaven.updateby import cum_sum, rolling_sum_tick
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = i",
        "Y = randomInt(0, 10)",
    ]
)

result = source.update_by(
    ops=[
        cum_sum(cols=["SumX = X"]),
        rolling_sum_tick(cols=["RollingSumY = Y"], rev_ticks=2, fwd_ticks=1),
    ],
    by=["Letter", "Truth"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [Rolling aggregations](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [`agg_by`](../group-and-aggregate/aggBy.md)
- [`cum_count_where`](./cum-count-where.md)
- [`cum_max`](./cum-max.md)
- [`cum_min`](./cum-min.md)
- [`cum_prod`](./cum-prod.md)
- [`cum_sum`](./cum-sum.md)
- [`delta`](./delta.md)
- [`DeltaControl`](./DeltaControl.md)
- [`ema_tick`](./ema-tick.md)
- [`ema_time`](./ema-time.md)
- [`emmax_tick`](./emmax-tick.md)
- [`emmax_time`](./emmax-time.md)
- [`emmin_tick`](./emmin-tick.md)
- [`emmin_time`](./emmin-time.md)
- [`empty_table`](../create/emptyTable.md)
- [`ems_tick`](./ems-tick.md)
- [`ems_time`](./ems-time.md)
- [`emstd_tick`](./emstd-tick.md)
- [`emstd_time`](./emstd-time.md)
- [`forward_fill`](./forward-fill.md)
- [`OperationControl`](./OperationControl.md)
- [`rolling_avg_tick`](./rolling-avg-tick.md)
- [`rolling_avg_time`](./rolling-avg-time.md)
- [`rolling_count_tick`](./rolling-count-tick.md)
- [`rolling_count_time`](./rolling-count-time.md)
- [`rolling_count_where_tick`](./rolling-count-where-tick.md)
- [`rolling_count_where_time`](./rolling-count-where-time.md)
- [`rolling_formula_tick`](./rolling-formula-tick.md)
- [`rolling_formula_time`](./rolling-formula-time.md)
- [`rolling_group_tick`](./rolling-group-tick.md)
- [`rolling_group_time`](./rolling-group-time.md)
- [`rolling_max_tick`](./rolling-max-tick.md)
- [`rolling_max_time`](./rolling-max-time.md)
- [`rolling_min_tick`](./rolling-min-tick.md)
- [`rolling_min_time`](./rolling-min-time.md)
- [`rolling_prod_tick`](./rolling-prod-tick.md)
- [`rolling_prod_time`](./rolling-prod-time.md)
- [`rolling_std_tick`](./rolling-std-tick.md)
- [`rolling_std_time`](./rolling-std-time.md)
- [`rolling_sum_tick`](./rolling-sum-tick.md)
- [`rolling_sum_time`](./rolling-sum-time.md)
- [`rolling_wavg_tick`](./rolling-wavg-tick.md)
- [`rolling_wavg_time`](./rolling-wavg-time.md)
- [`update`](../select/update.md)
- [`update_by` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.update_by)
- [`UpdateByOperation` Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.UpdateByOperation)
