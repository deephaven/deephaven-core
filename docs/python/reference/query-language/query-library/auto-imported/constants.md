---
title: Constants
---

The constants on this page come from [`QueryConstants`](/core/javadoc/io/deephaven/util/QueryConstants.html). They are auto-imported, so a [query string](../../../../how-to-guides/query-string-overview.md) can use them by name, without a class or package prefix. The name of each constant starts with its meaning and ends with its type:

- `NULL_` constants are the values that represent [null](../../types/nulls.md) in Deephaven. Each primitive type except `boolean` reserves one of its values for null. Names that end in `_BOXED` hold the same null value as a boxed object.
- `MIN_` and `MAX_` constants are the smallest and largest non-null values of a type. For `float` and `double`, these are negative and positive infinity, and the `MIN_FINITE_` and `MAX_FINITE_` constants are the finite limits.
- `MIN_POS_` constants are the smallest values that are greater than zero.
- `NEG_INFINITY_`, `POS_INFINITY_`, and `NAN_` constants are the special `float` and `double` values.

In the following example, `NULL_INT` replaces values that are out of range:

```python order=result,source
from deephaven import new_table
from deephaven.column import int_col

source = new_table([int_col("Reading", [12, 999, 47])])

result = source.update("Valid = Reading > 100 ? NULL_INT : Reading")
```

## Constants

| Type     | Name                | Signature                                                                                             | Description                                                                                        |
| -------- | ------------------- | ----------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| CONSTANT | MAX_BYTE            | [byte](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_BYTE)              | The largest `byte`: `127`.                                                                         |
| CONSTANT | MAX_CHAR            | [char](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_CHAR)              | The largest non-null `char`: `65534`. `NULL_CHAR` reserves `65535`.                                |
| CONSTANT | MAX_DOUBLE          | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_DOUBLE)          | The largest `double`: positive infinity, the same as `POS_INFINITY_DOUBLE`.                        |
| CONSTANT | MAX_FINITE_DOUBLE   | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_FINITE_DOUBLE)   | The largest finite `double`: `1.7976931348623157E308`.                                             |
| CONSTANT | MAX_FINITE_FLOAT    | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_FINITE_FLOAT)     | The largest finite `float`: `3.4028235E38`.                                                        |
| CONSTANT | MAX_FLOAT           | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_FLOAT)            | The largest `float`: positive infinity, the same as `POS_INFINITY_FLOAT`.                          |
| CONSTANT | MAX_INT             | [int](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_INT)                | The largest `int`: `2147483647`.                                                                   |
| CONSTANT | MAX_LONG            | [long](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_LONG)              | The largest `long`: `9223372036854775807`.                                                         |
| CONSTANT | MAX_SHORT           | [short](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MAX_SHORT)            | The largest `short`: `32767`.                                                                      |
| CONSTANT | MIN_BYTE            | [byte](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_BYTE)              | The smallest non-null `byte`: `-127`. `NULL_BYTE` reserves `-128`.                                 |
| CONSTANT | MIN_CHAR            | [char](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_CHAR)              | The smallest `char`: `0`.                                                                          |
| CONSTANT | MIN_DOUBLE          | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_DOUBLE)          | The smallest `double`: negative infinity, the same as `NEG_INFINITY_DOUBLE`.                       |
| CONSTANT | MIN_FINITE_DOUBLE   | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_FINITE_DOUBLE)   | The smallest finite `double` that is not null: `-1.7976931348623155E308`.                          |
| CONSTANT | MIN_FINITE_FLOAT    | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_FINITE_FLOAT)     | The smallest finite `float` that is not null: `-3.4028233E38`.                                     |
| CONSTANT | MIN_FLOAT           | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_FLOAT)            | The smallest `float`: negative infinity, the same as `NEG_INFINITY_FLOAT`.                         |
| CONSTANT | MIN_INT             | [int](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_INT)                | The smallest non-null `int`: `-2147483647`. `NULL_INT` reserves `-2147483648`.                     |
| CONSTANT | MIN_LONG            | [long](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_LONG)              | The smallest non-null `long`: `-9223372036854775807`. `NULL_LONG` reserves `-9223372036854775808`. |
| CONSTANT | MIN_POS_DOUBLE      | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_POS_DOUBLE)      | The smallest `double` that is greater than zero: `4.9E-324`.                                       |
| CONSTANT | MIN_POS_FLOAT       | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_POS_FLOAT)        | The smallest `float` that is greater than zero: `1.4E-45`.                                         |
| CONSTANT | MIN_SHORT           | [short](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#MIN_SHORT)            | The smallest non-null `short`: `-32767`. `NULL_SHORT` reserves `-32768`.                           |
| CONSTANT | NAN_DOUBLE          | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NAN_DOUBLE)          | The `double` NaN (not-a-number) value.                                                             |
| CONSTANT | NAN_FLOAT           | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NAN_FLOAT)            | The `float` NaN (not-a-number) value.                                                              |
| CONSTANT | NEG_INFINITY_DOUBLE | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NEG_INFINITY_DOUBLE) | The `double` negative infinity.                                                                    |
| CONSTANT | NEG_INFINITY_FLOAT  | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NEG_INFINITY_FLOAT)   | The `float` negative infinity.                                                                     |
| CONSTANT | NULL_BOOLEAN        | [Boolean](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_BOOLEAN)       | The null `Boolean`, which is a Java `null`.                                                        |
| CONSTANT | NULL_BYTE           | [byte](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_BYTE)             | The null `byte`: `-128`, which is the smallest `byte` in Java.                                     |
| CONSTANT | NULL_BYTE_BOXED     | [Byte](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_BYTE_BOXED)       | The null `byte` value as a boxed `Byte`.                                                           |
| CONSTANT | NULL_CHAR           | [char](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_CHAR)             | The null `char`: `65535`, which is the largest `char` in Java.                                     |
| CONSTANT | NULL_CHAR_BOXED     | [Character](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_CHAR_BOXED)  | The null `char` value as a boxed `Character`.                                                      |
| CONSTANT | NULL_DOUBLE         | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_DOUBLE)         | The null `double`: `-1.7976931348623157E308`, which is the smallest finite `double` in Java.       |
| CONSTANT | NULL_DOUBLE_BOXED   | [Double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_DOUBLE_BOXED)   | The null `double` value as a boxed `Double`.                                                       |
| CONSTANT | NULL_FLOAT          | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_FLOAT)           | The null `float`: `-3.4028235E38`, which is the smallest finite `float` in Java.                   |
| CONSTANT | NULL_FLOAT_BOXED    | [Float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_FLOAT_BOXED)     | The null `float` value as a boxed `Float`.                                                         |
| CONSTANT | NULL_INT            | [int](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_INT)               | The null `int`: `-2147483648`, which is the smallest `int` in Java.                                |
| CONSTANT | NULL_INT_BOXED      | [Integer](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_INT_BOXED)     | The null `int` value as a boxed `Integer`.                                                         |
| CONSTANT | NULL_LONG           | [long](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_LONG)             | The null `long`: `-9223372036854775808`, which is the smallest `long` in Java.                     |
| CONSTANT | NULL_LONG_BOXED     | [Long](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_LONG_BOXED)       | The null `long` value as a boxed `Long`.                                                           |
| CONSTANT | NULL_SHORT          | [short](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_SHORT)           | The null `short`: `-32768`, which is the smallest `short` in Java.                                 |
| CONSTANT | NULL_SHORT_BOXED    | [Short](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#NULL_SHORT_BOXED)     | The null `short` value as a boxed `Short`.                                                         |
| CONSTANT | POS_INFINITY_DOUBLE | [double](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#POS_INFINITY_DOUBLE) | The `double` positive infinity.                                                                    |
| CONSTANT | POS_INFINITY_FLOAT  | [float](https://deephaven.io/core/javadoc/io/deephaven/util/QueryConstants.html#POS_INFINITY_FLOAT)   | The `float` positive infinity.                                                                     |

## Related documentation

- [An overview of query strings](../../../../how-to-guides/query-string-overview.md)
- [Built-in query language functions](../../../../how-to-guides/built-in-functions.md)
- [Null, NaN, and infinity values](../../../../how-to-guides/null-inf-nan.md)
- [Auto-imported functions](./index.md)
- [Nulls](../../types/nulls.md)
- [NaNs](../../types/NaNs.md)
