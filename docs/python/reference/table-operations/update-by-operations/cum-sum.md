---
title: cum_sum
---

`cum_sum` calculates a cumulative sum in an [`update_by`](./updateBy.md) table operation. Each output row holds the sum of the input column's values from the first row of its group up to and including the current row.

The grouping columns are the columns named in the `by` argument of [`update_by`](./updateBy.md). Each unique combination of their values forms a group. With no grouping columns, the whole table is one group.

`cum_sum` skips [null](../../query-language/types/nulls.md) input values. A row with a null input holds the previous sum, or null if no earlier row in its group has a non-null value. In `float` and `double` columns, a [NaN](../../query-language/types/NaNs.md) input makes the sum NaN for that row and every later row in its group.

`BigInteger` sums are exact. `BigDecimal` sums are rounded, as [`BigDecimal` precision](#bigdecimal-precision) describes.

## Syntax

```python syntax
cum_sum(cols: str | Sequence[str]) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The column(s) to be operated on.

- `NewCol = Col` writes the cumulative sum of `Col` to a new column, `NewCol`.
- A column name given alone, such as `X`, replaces that column with its cumulative sum.
- `None` or an empty list replaces every applicable column, other than the grouping columns named in `by`, with its cumulative sum.

Applicable columns are `byte`, `short`, `int`, `long`, `float`, `double`, `char`, and `boolean` columns, plus `BigInteger` and `BigDecimal` columns. The output column type depends on the input column type:

- `byte`, `short`, `int`, `long`, `char`, and `boolean` columns produce `long` sums. A `long` sum wraps around without an error if it exceeds the `long` range.
- A `boolean` value counts as 1 for `true` and 0 for `false`, so the sum counts the `true` values. A `char` value adds its numeric (UTF-16) code.
- `float` and `double` columns produce `double` sums.
- `BigInteger` and `BigDecimal` columns keep the input type.

</Param>
</ParamTable>

## `BigDecimal` precision

By default, after each addition, `cum_sum` rounds a `BigDecimal` running sum to 16 significant digits (`MathContext.DECIMAL64`). The first non-null value in a group is not rounded.

`cum_sum` does not take an [`OperationControl`](./OperationControl.md), so the [`big_value_context`](./OperationControl.md#parameters) setting does not apply. The Python [`update_by`](./updateBy.md) has no per-call precision setting. To change the precision for every [`update_by`](./updateBy.md) call, start the server with the `UpdateByControl.mathContext` JVM system property:

- Values are `UNLIMITED`, `DECIMAL32`, `DECIMAL64` (the default), and `DECIMAL128`.
- Set the property with a [`-D` argument](../../../how-to-guides/configuration/configuration-properties.md#how-to-set-properties), for example `-DUpdateByControl.mathContext=DECIMAL128`.
- Setting the property in `deephaven.prop` has no effect.

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Examples

The following example performs an [`update_by`](./updateBy.md) on the `source` table using the `cum_sum` operation. The `by` argument is empty, so there are no grouping columns, and the cumulative sum covers all rows in the table.

```python order=source,result
from deephaven.updateby import cum_sum
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(ops=cum_sum(cols=["SumX = X"]), by=[])
```

The following example builds on the previous one by specifying `Letter` as the grouping column, so `cum_sum` calculates the cumulative sum of `X` for each unique letter.

```python order=source,result
from deephaven.updateby import cum_sum
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i"])

result = source.update_by(ops=cum_sum(cols=["SumX = X"]), by=["Letter"])
```

The following example builds on the previous one by calculating the cumulative sum of two columns using the same [`UpdateByOperation`](./updateBy.md#parameters).

```python order=source,result
from deephaven.updateby import cum_sum
from deephaven import empty_table

source = empty_table(10).update(
    ["Letter = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = randomInt(1, 11)"]
)

result = source.update_by(ops=cum_sum(cols=["SumX = X", "SumY = Y"]), by=["Letter"])
```

The following example builds on the previous one by specifying two grouping columns: `Letter` and `Truth`. Each group is a unique combination of the letter and boolean values in those two columns, so `cum_sum` calculates a separate cumulative sum for each combination.

```python order=source,result
from deephaven.updateby import cum_sum
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = randomBool()",
        "X = i",
        "Y = randomInt(1, 11)",
    ]
)

result = source.update_by(
    ops=cum_sum(cols=["SumX = X", "SumY = Y"]), by=["Letter", "Truth"]
)
```

The following example shows how `cum_sum` handles nulls. Row 0 has a null `X` and no earlier value, so its `SumX` is null. Row 3 has a null `X`, so its `SumX` repeats the sum from row 2.

```python order=source,result
from deephaven.updateby import cum_sum
from deephaven import empty_table

source = empty_table(6).update("X = (i == 0 || i == 3) ? NULL_INT : i")

result = source.update_by(ops=cum_sum(cols=["SumX = X"]))
```

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [Configuration properties](../../../how-to-guides/configuration/configuration-properties.md)
- [`empty_table`](../create/emptyTable.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [Null values](../../query-language/types/nulls.md)
- [NaNs](../../query-language/types/NaNs.md)
- [`OperationControl`](./OperationControl.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#CumSum(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.cum_sum)
