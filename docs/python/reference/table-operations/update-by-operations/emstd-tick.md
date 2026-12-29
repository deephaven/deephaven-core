---
title: emstd_tick
---

`emstd_tick` creates a tick-based exponential moving standard deviation (EMSTD) for an [`update_by`](./updateBy.md) table operation. A tick-based EMSTD decays by rows. For a time-based EMSTD, see [`emstd_time`](./emstd-time.md).

An EMSTD uses all preceding rows and gives recent rows more weight. For a standard deviation over a fixed window of rows or time, use [`rolling_std_tick`](./rolling-std-tick.md) or [`rolling_std_time`](./rolling-std-time.md).

The formula for the tick-based EMSTD of a column $X$ is:

$a = e^{\frac{-1}{\tau}}$

$\bar{x}_0 = x_0$

$\bar{x}_i = a*\bar{x}_{i-1} + (1-a)*x_i$

$s^2_0 = 0$

$s^2_i = a*(s^2_{i-1} + (1-a)*(x_i - \bar{x}_{i-1})^2)$

$s_i = \sqrt{s^2_i}$

Where:

- $i$ numbers the usable rows in the table. A usable row has a valid value: one that is not [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md). When the `by` argument of [`update_by`](./updateBy.md#parameters) names grouping columns, $i$ numbers the usable rows in each group separately.
- $a$ is the decay factor.
- $\tau$ is `decay_ticks`, an [input parameter](#parameters) to the method.
- $\bar{x}_i$ is the [exponential moving average](./ema-tick.md) of $X$ at row $i$.
- $s^2_i$ is the exponential moving variance of $X$ at row $i$.
- $s_i$ is the EMSTD of $X$ at row $i$.
- $x_i$ is the value of $X$ at row $i$.
- $x_0$ is the value of $X$ at the first usable row.

> [!NOTE]
> In the formula above, $s^2_0 = 0$ yields the correct results for subsequent calculations. However, sample variance for fewer than two data points is undefined, so the first usable row in each group produces `NaN`, or null when the output column is `BigDecimal`.

## Syntax

```python syntax
emstd_tick(
    decay_ticks: float,
    cols: str | Sequence[str],
    op_control: OperationControl | None = None,
) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="decay_ticks" type="float">

The decay rate in ticks (rows). Use a positive value. Larger values give earlier rows more weight, so the EMSTD changes more slowly.

</Param>
<Param name="cols" type="str | Sequence[str]">

The columns to calculate the EMSTD for, as a string or a sequence of strings:

- `"EmStdX = X"` writes the EMSTD of `X` to a new column, `EmStdX`.
- `"X"` replaces `X` with its EMSTD.
- An empty sequence calculates the EMSTD for every numeric and `char` column in the table except the grouping columns.

Output columns are `double`, or `BigDecimal` when the input is `BigDecimal` or `BigInteger`.

</Param>
<Param name="op_control" optional type="OperationControl | None">

Defines how [null](../../query-language/types/nulls.md) values, [NaN](../../query-language/types/NaNs.md) values, and the precision of `BigDecimal` and `BigInteger` calculations are handled. The default value is `None`, which uses the default [`OperationControl`](./OperationControl.md) settings: [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are skipped, and the precision is `DECIMAL128`.

</Param>
</ParamTable>

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Null and NaN handling

By default, a row that is not usable is skipped and does not count as a tick. A skipped row repeats the previous EMSTD value. When no usable row precedes it, the result is `NaN`, or null when the output column is `BigDecimal`.

To change how [null](../../query-language/types/nulls.md) and [NaN](../../query-language/types/NaNs.md) values are handled, pass an [`OperationControl`](./OperationControl.md). [Bad data behaviors](./OperationControl.md#bad-data-behaviors) describes the available settings, and the [`OperationControl` examples](./OperationControl.md#examples) show them with [`ema_tick`](./ema-tick.md). With `RESET`, the result is `NaN` for the [null](../../query-language/types/nulls.md) or [NaN](../../query-language/types/NaNs.md) row and for the next usable row, which starts a new EMSTD. Both results are null when the output column is `BigDecimal`.

## Examples

### One EMSTD column, no groups

The following example calculates the tick-based EMSTD of the `X` column with a `decay_ticks` of 2 and writes the result to the `EmStdX` column. No grouping columns are given, so the EMSTD covers all rows.

```python order=result,source
from deephaven.updateby import emstd_tick
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(ops=emstd_tick(decay_ticks=2, cols=["EmStdX = X"]))
```

The first row of `EmStdX` is `NaN` because a standard deviation needs at least two values.

### One EMSTD column, one grouping column

The following example extends [One EMSTD column, no groups](#one-emstd-column-no-groups), which computes the EMSTD of `X` with `decay_ticks=2`. It passes `Letter` as the grouping column in the `by` argument, so `emstd_tick` calculates the EMSTD separately for each letter.

```python order=result,source
from deephaven.updateby import emstd_tick
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(
    ops=emstd_tick(decay_ticks=2, cols=["EmStdX = X"]), by=["Letter"]
)
```

### Multiple EMSTD columns, multiple grouping columns

The following example extends [One EMSTD column, one grouping column](#one-emstd-column-one-grouping-column) in two ways. It calculates the EMSTD of both `X` and `Y` in a single [`UpdateByOperation`](./updateBy.md#parameters). It also groups on unique combinations of the `Letter` and `Truth` columns.

```python order=result,source
from deephaven.updateby import emstd_tick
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
    ops=emstd_tick(decay_ticks=2, cols=["EmStdX = X", "EmStdY = Y"]),
    by=["Letter", "Truth"],
)
```

### Multiple EMSTD operations, multiple grouping columns

The following example uses the same columns and groups as [Multiple EMSTD columns, multiple grouping columns](#multiple-emstd-columns-multiple-grouping-columns), but gives each of `X` and `Y` a separate [`UpdateByOperation`](./updateBy.md#parameters) with its own decay rate: 2 rows for `X` and 4 rows for `Y`. Each output column name includes its decay rate.

```python order=result,source
from deephaven.updateby import emstd_tick
from deephaven import empty_table

source = empty_table(20).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = i",
        "Y = randomInt(5, 10)",
    ]
)

emstd_x = emstd_tick(decay_ticks=2, cols=["EmStdX2rows = X"])
emstd_y = emstd_tick(decay_ticks=4, cols=["EmStdY4rows = Y"])

result = source.update_by(ops=[emstd_x, emstd_y], by=["Letter", "Truth"])
```

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [How to create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [How to calculate exponential moving aggregations](../../../how-to-guides/rolling-aggregations.md#exponential-moving-aggregations)
- [How to handle null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [`emstd_time`](./emstd-time.md)
- [`rolling_std_tick`](./rolling-std-tick.md)
- [`rolling_std_time`](./rolling-std-time.md)
- [`ema_tick`](./ema-tick.md)
- [`OperationControl`](./OperationControl.md)
- [NaN values](../../query-language/types/NaNs.md)
- [Null values](../../query-language/types/nulls.md)
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.emstd_tick)
