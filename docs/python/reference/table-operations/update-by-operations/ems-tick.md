---
title: ems_tick
---

`ems_tick` creates a tick-based exponential moving sum (EMS) for an [`update_by`](./updateBy.md) table operation. A tick-based EMS decays by rows: the contribution of each value shrinks as more rows follow it. For a time-based EMS, see [`ems_time`](./ems-time.md).

An EMS reflects both the size and the number of recent values. For a smoothed value on the same scale as the data, use an exponential moving average with [`ema_tick`](./ema-tick.md).

The formula for the tick-based EMS of a column $X$ is:

$a = e^{\frac{-1}{\tau}}$

$\mathcal{S}_0 = x_0$

$\mathcal{S}_i = a*\mathcal{S}_{i-1} + x_i$

Where:

- $i$ numbers the usable rows in the table. A usable row has a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $a$ is the decay factor.
- $\tau$ is `decay_ticks`, an [input parameter](#parameters) to the method.
- $\mathcal{S}_i$ is the EMS of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

## Syntax

```python syntax
ems_tick(
    decay_ticks: float,
    cols: str | Sequence[str],
    op_control: OperationControl | None = None,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="decay_ticks" type="float">

The decay rate in ticks (rows). Use a positive value. Larger values make the contributions of earlier rows decay more slowly.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the EMS for, as a string or a sequence of strings:

- `"EmsX = X"` writes the EMS of `X` to a new column, `EmsX`.
- `"X"` replaces `X` with its EMS.
- An empty sequence calculates the EMS for every numeric and `char` column in the table except the grouping columns.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
<Param name="op_control" optional type="OperationControl | None">

Defines how [null](../../query-language/types/nulls.md) values, [NaN](../../query-language/types/NaNs.md) values, and the precision of `BigDecimal` and `BigInteger` calculations are handled. The default value is `None`, which uses the default [`OperationControl`](./OperationControl.md) settings: [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are skipped, and the precision is `DECIMAL128`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Null and NaN handling

By default, a row that is not usable is skipped and does not count as a tick. A skipped row repeats the previous EMS value. When no usable row precedes it, the result is null.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with [`ema_tick`](./ema-tick.md).

## Examples

### One EMS column, no groups

The following example calculates the tick-based EMS of the `X` column with a `decay_ticks` of 2 and writes the result to the `EmsX` column. No grouping columns are given, so the EMS covers all rows.

```python order=result,source
from deephaven.updateby import ems_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)"]
)

result = source.update_by(ops=ems_tick(decay_ticks=2, cols=["EmsX = X"]))
```

### One EMS column, one grouping column

The following example extends [One EMS column, no groups](#one-ems-column-no-groups), which computes the EMS of `X` with `decay_ticks=2`. It passes `Letter` as the grouping column in the `by` argument, so `ems_tick` calculates the EMS separately for each letter.

```python order=result,source
from deephaven.updateby import ems_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)"]
)

result = source.update_by(ops=ems_tick(decay_ticks=2, cols=["EmsX = X"]), by=["Letter"])
```

### Multiple EMS columns, multiple grouping columns

The following example extends [One EMS column, one grouping column](#one-ems-column-one-grouping-column) in two ways. It calculates the EMS of both `X` and `Y` in a single [`UpdateByOperation`](./updateBy.md#parameters). It also groups on unique combinations of the `Letter` and `Truth` columns.

```python order=result,source
from deephaven.updateby import ems_tick
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = randomInt(0, 25)",
    ]
)

result = source.update_by(
    ops=ems_tick(decay_ticks=2, cols=["EmsX = X", "EmsY = Y"]), by=["Letter", "Truth"]
)
```

### Multiple EMS operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EMS columns, multiple grouping columns](#multiple-ems-columns-multiple-grouping-columns), but gives `X` and `Y` each a separate [`UpdateByOperation`](./updateBy.md#parameters) with its own decay rate: 2 rows for `X` and 4 rows for `Y`. Each output column name includes its decay rate.

```python order=result,source
from deephaven.updateby import ems_tick
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = randomInt(0, 25)",
    ]
)

ems_x = ems_tick(decay_ticks=2, cols=["EmsX2rows = X"])
ems_y = ems_tick(decay_ticks=4, cols=["EmsY4rows = Y"])

result = source.update_by(ops=[ems_x, ems_y], by=["Letter", "Truth"])
```

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to use exponential moving aggregations](../../../how-to-guides/rolling-aggregations.md#exponential-moving-aggregations)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`ems_time`](./ems-time.md)
- [`ema_tick`](./ema-tick.md)
- [`OperationControl`](./OperationControl.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.ems_tick)
