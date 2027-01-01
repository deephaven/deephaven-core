---
title: Nulls
---

Null values indicate that a value does not exist in the data. Object types, such as `String` and `Instant`, store a null as a standard `null` reference, which corresponds to `None` in Python. Primitive types, such as `double` and `int`, cannot store a `null` reference, so Deephaven reserves one value from the range of each type to represent null. A null is different from a [NaN](./NaNs.md), which is the result of an undefined calculation.

## Null constants

The query language has a null constant for each primitive type except `boolean`, and `NULL_BOOLEAN` for `Boolean` columns:

| Type      | Constant       | Reserved value                             |
| --------- | -------------- | ------------------------------------------ |
| `Boolean` | `NULL_BOOLEAN` | `null`                                     |
| `byte`    | `NULL_BYTE`    | -128                                       |
| `char`    | `NULL_CHAR`    | 65,535                                     |
| `short`   | `NULL_SHORT`   | -32,768                                    |
| `int`     | `NULL_INT`     | -2,147,483,648                             |
| `long`    | `NULL_LONG`    | -9,223,372,036,854,775,808                 |
| `float`   | `NULL_FLOAT`   | the lowest finite `float`, about -3.4E38   |
| `double`  | `NULL_DOUBLE`  | the lowest finite `double`, about -1.8E308 |

In Python code, the [`deephaven.constants`](/core/pydoc/code/deephaven.constants.html) module provides the same constants. The following example prints their values:

```python order=:log
from deephaven.constants import (
    NULL_BYTE,
    NULL_SHORT,
    NULL_INT,
    NULL_LONG,
    NULL_FLOAT,
    NULL_DOUBLE,
    NULL_CHAR,
)

nulls = {
    "byte": NULL_BYTE,
    "short": NULL_SHORT,
    "int": NULL_INT,
    "long": NULL_LONG,
    "float": NULL_FLOAT,
    "double": NULL_DOUBLE,
    "char": NULL_CHAR,
}
print(nulls)
```

## Detect nulls

To detect null values, use the [`isNull`](../query-library/auto-imported/basic.md) function:

```python order=source,result
from deephaven import new_table
from deephaven.column import int_col, double_col
from deephaven.constants import NULL_INT, NULL_DOUBLE

source = new_table(
    [double_col("Doubles", [NULL_DOUBLE, 0.0]), int_col("Integers", [NULL_INT, 0])]
)

result = source.update(
    formulas=["NullDoubles = isNull(Doubles)", "NullIntegers = isNull(Integers)"]
)
```

To remove rows with null values, use the function in a [`where`](../../table-operations/filter/where.md) filter, as in `!isNull(Doubles)`. To replace null values, see [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md#replace-values).

## Related documentation

- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Basic functions](../query-library/auto-imported/basic.md)
- [Constants](../query-library/auto-imported/constants.md)
- [NaNs](./NaNs.md)
- [`double_col`](../../table-operations/create/doubleCol.md)
- [`int_col`](../../table-operations/create/intCol.md)
- [`new_table`](../../table-operations/create/newTable.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [`deephaven.constants` Pydoc](/core/pydoc/code/deephaven.constants.html)
