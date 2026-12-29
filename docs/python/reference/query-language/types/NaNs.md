---
title: NaNs
---

NaN (not-a-number) values indicate undefined numeric results, such as the square root of a negative number. Only the floating-point types, `float` and `double`, have NaN values. A NaN is different from a [null](./nulls.md), which indicates that a value does not exist.

## NaN constants

The query language has a NaN constant for each floating-point type:

| Type     | Constant     |
| -------- | ------------ |
| `float`  | `NAN_FLOAT`  |
| `double` | `NAN_DOUBLE` |

The following example uses both constants in a query string:

```python order=result
from deephaven import empty_table

result = empty_table(1).update(
    formulas=["FloatNaN = NAN_FLOAT", "DoubleNaN = NAN_DOUBLE"]
)
```

## Calculations that produce NaNs

NaNs typically come from calculations on a dataset. In the following example, the square root of a negative number is NaN. [`sqrt`](../query-library/auto-imported/math.md) returns a `double`, so a [cast](../control-flow/casting.md) keeps `FloatRoot` a `float` column:

```python test-set=1 order=source,result
from deephaven import new_table
from deephaven.column import float_col, double_col

source = new_table(
    [float_col("Floats", [-1.0, 4.0]), double_col("Doubles", [-1.0, 4.0])]
)

result = source.update(
    formulas=["FloatRoot = (float)sqrt(Floats)", "DoubleRoot = sqrt(Doubles)"]
)
```

## Detect NaNs

A NaN does not equal any value, including another NaN, so `X == NAN_DOUBLE` is never `true` when `X` is a `float` or `double` column. To detect NaN values, use the [`isNaN`](/core/javadoc/io/deephaven/function/Numeric.html#isNaN(double)) function. It returns `false` for null values:

```python test-set=1 order=detected
detected = result.update(
    formulas=[
        "FloatRootIsNaN = isNaN(FloatRoot)",
        "DoubleRootIsNaN = isNaN(DoubleRoot)",
    ]
)
```

To remove rows with NaN values, use the function in a [`where`](../../table-operations/filter/where.md) filter, as in `!isNaN(DoubleRoot)`. To replace NaN values, see [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md#replace-values).

## Related documentation

- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Casting](../control-flow/casting.md)
- [Constants](../query-library/auto-imported/constants.md)
- [Math functions](../query-library/auto-imported/math.md)
- [Nulls](./nulls.md)
- [`double_col`](../../table-operations/create/doubleCol.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`float_col`](../../table-operations/create/floatCol.md)
- [`new_table`](../../table-operations/create/newTable.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [`isNaN` Javadoc](/core/javadoc/io/deephaven/function/Numeric.html#isNaN(double))
