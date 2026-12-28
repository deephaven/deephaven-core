---
title: ema_tick
---

`ema_tick` creates a tick-based exponential moving average (EMA) for an [`update_by`](./updateBy.md) table operation. A tick-based EMA decays by rows. For a time-based EMA, see [`ema_time`](./ema-time.md). The formula for the tick-based EMA of a column $X$ is:

$a = e^{\frac{-1}{\tau}}$

$\bar{x}_0 = x_0$

$\bar{x}_i = a*\bar{x}_{i-1} + (1-a)*x_i$

Where:

- $a$ is the decay factor.
- $\tau$ is `decay_ticks`, an [input parameter](#parameters) to the method.
- $\bar{x}_i$ is the exponential moving average of $X$ at row $i$.
- $\bar{x}_0$ is the first EMA value. It equals $x_0$, the first value in the group that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). With no grouping columns, the whole table is one group. This rule describes the default [`OperationControl`](./OperationControl.md) settings.
- $x_i$ is the current value.
- $i$ denotes the row. $i - 1$ is the previous row in the same group that has a valid value.

By default, rows with [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) values are skipped, as [Null and NaN handling](#null-and-nan-handling) describes.

## Syntax

```python syntax
ema_tick(
    decay_ticks: float,
    cols: str | Sequence[str],
    op_control: OperationControl | None = None,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="decay_ticks" type="float">

The decay rate in ticks (rows). Larger values give earlier rows more weight, so the EMA changes more slowly.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the EMA for, as `"Output = Input"` expressions such as `"EmaX = X"`. A bare column name, such as `"X"`, replaces that column with its EMA. `cols` also accepts a single column as a string. If empty, `ema_tick` calculates the EMA for every numeric and `char` column in the table except the grouping columns. Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
<Param name="op_control" optional type="OperationControl | None">

Defines how special cases should behave. The default value is `None`, which uses default [`OperationControl`](./OperationControl.md) settings.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Null and NaN handling

By default, a row with a [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) value is skipped and does not count as a tick. A skipped row repeats the previous EMA value, or is null when no earlier row in the group has a valid value.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with `ema_tick`.

## Examples

### One EMA column, no groups

The following example calculates the tick-based EMA of the `X` column and writes the result to the `EmaX` column. It sets `decay_ticks` to 2 and specifies no grouping columns, so `ema_tick` calculates the EMA over all rows.

```python order=result,source
from deephaven.updateby import ema_tick
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(ops=ema_tick(decay_ticks=2, cols=["EmaX = X"]))
```

### One EMA column, one grouping column

The following example extends [One EMA column, no groups](#one-ema-column-no-groups), which computes the EMA of `X` with `decay_ticks=2`. It passes `Letter` as the grouping column in the `by` argument, so `ema_tick` calculates the EMA separately for each letter.

```python order=result,source
from deephaven.updateby import ema_tick
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(ops=ema_tick(decay_ticks=2, cols=["EmaX = X"]), by=["Letter"])
```

### Multiple EMA columns, multiple grouping columns

The following example extends [One EMA column, one grouping column](#one-ema-column-one-grouping-column) in two ways. It calculates the EMA of both `X` and `Y` in a single [`UpdateByOperation`](./updateBy.md#parameters). It also groups on unique combinations of the `Letter` and `Truth` columns.

```python order=result,source
from deephaven.updateby import ema_tick
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = i",
        "Y = randomInt(5, 10)",
    ]
)

result = source.update_by(
    ops=ema_tick(decay_ticks=2, cols=["EmaX = X", "EmaY = Y"]), by=["Letter", "Truth"]
)
```

### Multiple EMA operations, multiple grouping columns

The following example uses the same table and groups as [Multiple EMA columns, multiple grouping columns](#multiple-ema-columns-multiple-grouping-columns), but gives `X` and `Y` separate [`UpdateByOperation`](./updateBy.md#parameters)s with different decay rates: 2 rows for `X` and 4 rows for `Y`. Each output column name includes its decay rate.

```python order=result,source
from deephaven.updateby import ema_tick
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = i",
        "Y = randomInt(5, 10)",
    ]
)

ema_x = ema_tick(decay_ticks=2, cols=["EmaX2rows = X"])
ema_y = ema_tick(decay_ticks=4, cols=["EmaY4rows = Y"])

result = source.update_by(ops=[ema_x, ema_y], by=["Letter", "Truth"])
```

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to calculate an EMA](../../../how-to-guides/rolling-aggregations.md#exponential-moving-aggregations)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`ema_time`](./ema-time.md)
- [`OperationControl`](./OperationControl.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.ema_tick)
