---
title: CumProd
---

`CumProd` calculates a cumulative product in an [`updateBy`](./updateBy.md) table operation. Each output row holds the product of the input column's values from the first row of its group up to and including the current row.

A group is the set of rows that share the same values in the grouping columns passed to [`updateBy`](./updateBy.md#parameters), or the whole table when none are given.

`CumProd` skips [null](../../query-language/types/nulls.md) input values. A row with a null input holds the previous product, or null if no earlier row in its group has a non-null value. In `float` and `double` columns, a [NaN](../../query-language/types/NaNs.md) input makes the product NaN for that row and every later row in its group.

## Syntax

```groovy syntax
CumProd(pairs...)
```

## Parameters

<ParamTable>
<Param name="pairs" type="String...">

The column(s) to be operated on. These can include expressions to rename the output columns (e.g., `NewCol = Col`). A column given without a new name, such as `X`, is replaced by its cumulative product. With no pairs, as in `CumProd()`, `CumProd` calculates the cumulative product of every numeric column in the table except the grouping columns, and each result replaces its input column.

Applicable columns are `byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, and `BigDecimal` columns. The output column type depends on the input column type:

- `byte`, `short`, `int`, and `long` columns produce `long` products. A product that exceeds the `long` range wraps around without an error.
- `float` and `double` columns produce `double` products.
- `BigInteger` and `BigDecimal` columns keep the input type.

</Param>
</ParamTable>

## `BigDecimal` precision

`BigInteger` products are exact. By default, after each multiplication, `CumProd` rounds a `BigDecimal` running product to 16 significant digits (`MathContext.DECIMAL64`). The first non-null value in a group is not rounded.

`CumProd` does not take an [`OperationControl`](./OperationControl.md), so the [`bigValueContext`](/core/javadoc/io/deephaven/api/updateby/OperationControl.Builder.html#bigValueContext(java.math.MathContext)) setting does not apply. `CumProd` uses the math context of the [`UpdateByControl`](./updateBy.md#parameters) passed to [`updateBy`](./updateBy.md). The [`CumSum` reference](./cum-sum.md#bigdecimal-precision) describes how to change the precision.

## Returns

An [`UpdateByOperation`](./updateBy.md#parameters) to be used in an [`updateBy`](./updateBy.md) table operation.

## Examples

The following example performs an [`updateBy`](./updateBy.md) on the `source` table using the `CumProd` operation. This example passes no grouping columns, so `CumProd` calculates the cumulative product across all rows of the table.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1")

result = source.updateBy(CumProd("ProdX = X"))
```

The following example builds on the previous one by specifying `Letter` as a grouping column, so `CumProd` calculates a separate cumulative product for each letter.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1")

result = source.updateBy(CumProd("ProdX = X"), "Letter")
```

The following example builds on the previous one by calculating the cumulative product of two columns using the same [`UpdateByOperation`](./updateBy.md#parameters).

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "X = i + 1", "Y = (i == 4) ? NULL_INT : i % 3 + 1")

result = source.updateBy(CumProd("ProdX = X", "ProdY = Y"), "Letter")
```

Row 4 has a null `Y`, so its `ProdY` repeats the previous product in group `A`, which is 3.

The following example builds on the previous one by specifying two grouping columns: `Letter` and `Truth`. Each unique pair of `Letter` and `Truth` values forms its own group.

```groovy order=source,result
source = emptyTable(10).update("Letter = (i % 2 == 0) ? `A` : `B`", "Truth = i % 3 == 0", "X = i + 1", "Y = (i == 4) ? NULL_INT : i % 3 + 1")

result = source.updateBy(CumProd("ProdX = X", "ProdY = Y"), "Letter", "Truth")
```

## Related documentation

- [How to use `updateBy`](../../../how-to-guides/rolling-aggregations.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Ternary conditional operator](../../../how-to-guides/ternary-if-how-to.md)
- [`emptyTable`](../create/emptyTable.md)
- [NaNs](../../query-language/types/NaNs.md)
- [Nulls](../../query-language/types/nulls.md)
- [`OperationControl`](./OperationControl.md)
- [`RollingProduct`](./rolling-product.md)
- [`update`](../select/update.md)
- [`updateBy`](./updateBy.md)
- [Javadoc](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html#CumProd(java.lang.String...))
