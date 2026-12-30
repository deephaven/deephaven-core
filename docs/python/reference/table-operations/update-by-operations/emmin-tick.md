---
title: emmin_tick
---

`emmin_tick` creates a tick-based exponential moving minimum (EM Min) for an [`update_by`](./updateBy.md) table operation. A tick-based EM Min decays by rows. For a time-based EM Min, see [`emmin_time`](./emmin-time.md). The formula for the tick-based EM Min of a column $X$ is:

$a = e^{\frac{-1}{\tau}}$

$\min_0(X) = x_0$

$\min_i(X) = \min(a*\min_{i-1}(X), \; x_i)$

Where:

- $i$ numbers the usable rows in the table. A usable row has a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $a$ is the decay factor.
- $\tau$ is `decay_ticks`, an [input parameter](#parameters) to the method.
- $\min_i(X)$ is the EM Min of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

Multiplying by $a$ moves the previous EM Min toward zero. In a column with only positive values, the EM Min therefore never increases under the default settings, and it approaches zero over successive rows. When the EM Min is negative, the decay raises it, so a later value can become the new EM Min even when it is higher than an earlier minimum.

## Syntax

```python syntax
emmin_tick(
    decay_ticks: float,
    cols: str | Sequence[str],
    op_control: OperationControl | None = None,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="decay_ticks" type="float">

The decay rate in ticks (rows). Use a positive value. Larger values make the previous EM Min decay toward zero more slowly.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the EM Min for, as a string or a sequence of strings:

- `"EmMinX = X"` writes the EM Min of `X` to a new column, `EmMinX`.
- `"X"` replaces `X` with its EM Min.
- An empty sequence calculates the EM Min for every numeric and `char` column in the table except the grouping columns.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
<Param name="op_control" optional type="OperationControl | None">

Defines how [null](../../query-language/types/nulls.md) values, [NaN](../../query-language/types/NaNs.md) values, and the precision of `BigDecimal` and `BigInteger` calculations are handled. The default value is `None`, which uses the default [`OperationControl`](./OperationControl.md) settings: [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are skipped, and the precision is `DECIMAL128`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Null and NaN handling

By default, a row that is not usable is skipped and does not count as a tick. A skipped row repeats the previous EM Min value. When no usable row precedes it, the result is null.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with [`ema_tick`](./ema-tick.md).

## Examples

### One EM Min column, no groups

The following example calculates the tick-based EM Min of the `X` column with a `decay_ticks` of 2 and writes the result to the `EmMinX` column. No grouping columns are given, so the EM Min covers all rows.

```python order=result,source
from deephaven.updateby import emmin_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(-25, 25)"]
)

result = source.update_by(ops=emmin_tick(decay_ticks=2, cols=["EmMinX = X"]))
```

When an `X` value is lower than the decayed previous EM Min, it becomes the new EM Min. Otherwise, the previous EM Min decays toward zero.

### One EM Min column, one grouping column

The following example extends [One EM Min column, no groups](#one-em-min-column-no-groups), which computes the EM Min of `X` with `decay_ticks=2`. It passes `Letter` as the grouping column in the `by` argument, so `emmin_tick` calculates the EM Min separately for each letter.

```python order=result,source
from deephaven.updateby import emmin_tick
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = randomInt(-25, 25)"]
)

result = source.update_by(
    ops=emmin_tick(decay_ticks=2, cols=["EmMinX = X"]), by=["Letter"]
)
```

Each EM Min value decays from the previous row with the same letter, which is two rows earlier in the table.

### Multiple EM Min columns, multiple grouping columns

The following example extends [One EM Min column, one grouping column](#one-em-min-column-one-grouping-column) in two ways. It calculates the EM Min of both `X` and `Y` in a single [`UpdateByOperation`](./updateBy.md#parameters). It also groups on unique combinations of the `Letter` and `Truth` columns.

```python order=result,source
from deephaven.updateby import emmin_tick
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(-25, 25)",
        "Y = randomInt(-25, 25)",
    ]
)

result = source.update_by(
    ops=emmin_tick(decay_ticks=2, cols=["EmMinX = X", "EmMinY = Y"]),
    by=["Letter", "Truth"],
)
```

### Multiple EM Min operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EM Min columns, multiple grouping columns](#multiple-em-min-columns-multiple-grouping-columns), but gives `X` and `Y` separate [`UpdateByOperation`](./updateBy.md#parameters) objects with different decay rates: 2 rows for `X` and 4 rows for `Y`. Each output column name includes its decay rate.

```python order=result,source
from deephaven.updateby import emmin_tick
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = randomInt(-25, 25)",
        "Y = randomInt(-25, 25)",
    ]
)

emmin_x = emmin_tick(decay_ticks=2, cols=["EmMinX2rows = X"])
emmin_y = emmin_tick(decay_ticks=4, cols=["EmMinY4rows = Y"])

result = source.update_by(ops=[emmin_x, emmin_y], by=["Letter", "Truth"])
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
- [`emmin_time`](./emmin-time.md)
- [`OperationControl`](./OperationControl.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.emmin_tick)
