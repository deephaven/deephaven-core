---
title: Nulls
---

Null values indicate that a value does not exist in the data. Object types, such as `String` and `Instant`, store a null as a standard `null` reference. Primitive types, such as `double` and `int`, cannot store a `null` reference, so Deephaven reserves one value from the range of each type to represent null. A null is different from a [NaN](./NaNs.md), which is the result of an undefined calculation.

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

The constants are also available in Groovy code. The following example prints their values. The cast to `int` prints `NULL_CHAR` as a number instead of a character:

```groovy order=:log
nulls = [byte: NULL_BYTE, short: NULL_SHORT, int: NULL_INT, long: NULL_LONG, float: NULL_FLOAT, double: NULL_DOUBLE, char: (int) NULL_CHAR]
println(nulls)
```

## Detect nulls

To detect null values, use the [`isNull`](../query-library/auto-imported/basic.md) function:

```groovy order=source,result
source = newTable(
    doubleCol("Doubles", NULL_DOUBLE, 0.0),
    intCol("Integers", NULL_INT, 0)
)

result = source.update(
    "NullDoubles = isNull(Doubles)",
    "NullIntegers = isNull(Integers)"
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
- [Query language functions](../query-library/query-language-function-reference.md)
- [`doubleCol`](../../table-operations/create/doubleCol.md)
- [`intCol`](../../table-operations/create/intCol.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [`QueryConstants` Javadoc](/core/javadoc/io/deephaven/util/QueryConstants.html)
