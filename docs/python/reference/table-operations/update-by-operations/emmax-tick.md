---
title: emmax_tick
---

`emmax_tick` creates a tick-based exponential moving maximum (EM Max) for an [`update_by`](./updateBy.md) table operation. A tick-based EM Max decays by rows. For a time-based EM Max, see [`emmax_time`](./emmax-time.md). The formula for the tick-based EM Max of a column $X$ is:

$a = e^{\frac{-1}{\tau}}$

$\max_0(X) = x_0$

$\max_i(X) = \max(a*\max_{i-1}(X), \; x_i)$

Where:

- $i$ numbers the usable rows in the table. A usable row has a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $a$ is the decay factor.
- $\tau$ is `decay_ticks`, an [input parameter](#parameters) to the method.
- $\max_i(X)$ is the EM Max of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

Multiplying by $a$ moves the previous EM Max toward zero. In a column with only negative values, the EM Max can therefore be higher than every value in the column.

## Syntax

```python syntax
emmax_tick(
    decay_ticks: float,
    cols: str | Sequence[str],
    op_control: OperationControl | None = None,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="decay_ticks" type="float">

The decay rate in ticks (rows). Use a positive value. Larger values make the previous EM Max decay toward zero more slowly.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the EM Max for, as a string or a sequence of strings:

- `"EmMaxX = X"` writes the EM Max of `X` to a new column, `EmMaxX`.
- `"X"` replaces `X` with its EM Max.
- An empty sequence calculates the EM Max for every numeric and `char` column in the table except the grouping columns.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
<Param name="op_control" optional type="OperationControl | None">

Defines how [null](../../query-language/types/nulls.md) values, [NaN](../../query-language/types/NaNs.md) values, and the precision of `BigDecimal` and `BigInteger` calculations are handled. The default value is `None`, which uses the default [`OperationControl`](./OperationControl.md) settings: [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are skipped, and the precision is `DECIMAL128`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Null and NaN handling

By default, a row that is not usable is skipped and does not count as a tick. A skipped row repeats the previous EM Max value. When no usable row precedes it, the result is null.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with [`ema_tick`](./ema-tick.md).

## Examples

### One EM Max column, no groups

The following example calculates the tick-based EM Max of the `X` column with a `decay_ticks` of 2 and writes the result to the `EmMaxX` column. No grouping columns are given, so the EM Max covers all rows.

```python order=result,source
from deephaven.updateby import emmax_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)"]
)

result = source.update_by(ops=emmax_tick(decay_ticks=2, cols=["EmMaxX = X"]))
```

When an `X` value is higher than the decayed previous EM Max, it becomes the new EM Max. Otherwise, the previous EM Max decays toward zero.

### One EM Max column, one grouping column

The following example extends [One EM Max column, no groups](#one-em-max-column-no-groups), which computes the EM Max of `X` with `decay_ticks=2`. It passes `Letter` as the grouping column in the `by` argument, so `emmax_tick` calculates the EM Max separately for each letter.

```python order=result,source
from deephaven.updateby import emmax_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(0, 25)"]
)

result = source.update_by(
    ops=emmax_tick(decay_ticks=2, cols=["EmMaxX = X"]), by=["Letter"]
)
```

Each EM Max value decays from the previous row with the same letter, which is two rows earlier in the table.

### Multiple EM Max columns, multiple grouping columns

The following example extends [One EM Max column, one grouping column](#one-em-max-column-one-grouping-column) in two ways. It calculates the EM Max of both `X` and `Y` in a single [`UpdateByOperation`](./updateBy.md#parameters). It also groups on unique combinations of the `Letter` and `Truth` columns.

```python order=result,source
from deephaven.updateby import emmax_tick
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
    ops=emmax_tick(decay_ticks=2, cols=["EmMaxX = X", "EmMaxY = Y"]),
    by=["Letter", "Truth"],
)
```

### Multiple EM Max operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EM Max columns, multiple grouping columns](#multiple-em-max-columns-multiple-grouping-columns), but gives `X` and `Y` separate [`UpdateByOperation`](./updateBy.md#parameters) objects with different decay rates: 2 rows for `X` and 4 rows for `Y`. Each output column name includes its decay rate.

```python order=result,source
from deephaven.updateby import emmax_tick
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(0, 25)",
        "Y = randomInt(0, 25)",
    ]
)

emmax_x = emmax_tick(decay_ticks=2, cols=["EmMaxX2rows = X"])
emmax_y = emmax_tick(decay_ticks=4, cols=["EmMaxY4rows = Y"])

result = source.update_by(ops=[emmax_x, emmax_y], by=["Letter", "Truth"])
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
- [`ema_tick`](./ema-tick.md)
- [`emmax_time`](./emmax-time.md)
- [`OperationControl`](./OperationControl.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.emmax_tick)
