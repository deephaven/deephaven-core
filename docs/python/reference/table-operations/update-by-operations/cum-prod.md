---
title: cum_prod
---

`cum_prod` calculates a cumulative product in an [`update_by`](./updateBy.md) table operation. Each output row holds the product of the input column's values from the first row of its group up to and including the current row.

A group is the set of rows that share the same values in the [`by`](./updateBy.md#parameters) columns of [`update_by`](./updateBy.md), or the whole table when `by` is omitted or empty.

`cum_prod` skips [null](../../query-language/types/nulls.md) input values. A row with a null input holds the previous product, or null if no earlier row in its group has a non-null value. In `float` and `double` columns, a [NaN](../../query-language/types/NaNs.md) input makes the product NaN for that row and every later row in its group.

## Syntax

```python syntax
cum_prod(cols: str | Sequence[str]) -> UpdateByOperation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The column(s) to be operated on. These can include expressions to rename the output columns (e.g., `NewCol = Col`). A column given without a new name, such as `X`, is replaced by its cumulative product. If `cols` is `None` or an empty list, `cum_prod` calculates the cumulative product of every numeric column in the table except the grouping columns named in `by`, and each result replaces its input column.

Applicable columns are `byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, and `BigDecimal` columns. The output column type depends on the input column type:

- `byte`, `short`, `int`, and `long` columns produce `long` products. A product that exceeds the `long` range wraps around without an error.
- `float` and `double` columns produce `double` products.
- `BigInteger` and `BigDecimal` columns keep the input type.

</Param>
</ParamTable>

## `BigDecimal` precision

`BigInteger` products are exact. By default, after each multiplication, `cum_prod` rounds a `BigDecimal` running product to 16 significant digits (`MathContext.DECIMAL64`). The first non-null value in a group is not rounded.

`cum_prod` does not take an [`OperationControl`](./OperationControl.md), so the [`big_value_context`](./OperationControl.md#parameters) setting does not apply. To change the precision, set the `UpdateByControl.mathContext` JVM system property, as the [`cum_sum` reference](./cum-sum.md#bigdecimal-precision) describes.

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`update_by`](./updateBy.md) table operation.

## Examples

The following example performs an [`update_by`](./updateBy.md) on the `source` table using the `cum_prod` operation. This example passes `by=[]`, so `cum_prod` calculates the cumulative product across all rows of the table.

```python order=source,result
from deephaven.updateby import cum_prod
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1"])

result = source.update_by(ops=cum_prod(cols=["ProdX = X"]), by=[])
```

The following example builds on the previous one by specifying `Letter` as a grouping column, so `cum_prod` calculates a separate cumulative product for each letter.

```python order=source,result
from deephaven.updateby import cum_prod
from deephaven import empty_table

source = empty_table(10).update(["Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1"])

result = source.update_by(ops=cum_prod(cols=["ProdX = X"]), by=["Letter"])
```

The following example builds on the previous one by calculating the cumulative product of two columns using the same [`UpdateByOperation`](./updateBy.md#parameters).

```python order=source,result
from deephaven.updateby import cum_prod
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "X = i + 1",
        "Y = (i == 4) ? NULL_INT : i % 3 + 1",
    ]
)

result = source.update_by(ops=cum_prod(cols=["ProdX = X", "ProdY = Y"]), by=["Letter"])
```

Row 4 has a null `Y`, so its `ProdY` repeats the previous product in group `A`, which is 3.

The following example builds on the previous one by specifying two grouping columns: `Letter` and `Truth`. Each unique pair of `Letter` and `Truth` values forms its own group.

```python order=source,result
from deephaven.updateby import cum_prod
from deephaven import empty_table

source = empty_table(10).update(
    [
        "Letter = (i % 2 == 0) ? `A` : `B`",
        "Truth = i % 3 == 0",
        "X = i + 1",
        "Y = (i == 4) ? NULL_INT : i % 3 + 1",
    ]
)

result = source.update_by(
    ops=cum_prod(cols=["ProdX = X", "ProdY = Y"]), by=["Letter", "Truth"]
)
```

## Related documentation

- [How to use `update_by`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`empty_table`](../create/emptyTable.md)
- [NaNs](../../query-language/types/NaNs.md)
- [Nulls](../../query-language/types/nulls.md)
- [`OperationControl`](./OperationControl.md)
- [`rolling_prod_tick`](./rolling-prod-tick.md)
- [`rolling_prod_time`](./rolling-prod-time.md)
- [`update`](../select/update.md)
- [`update_by`](./updateBy.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#CumProd(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.updateby.html#deephaven.updateby.cum_prod)
