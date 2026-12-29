---
title: Data types
---

This page lists the casting functions, type and array utility classes, compressed strings, and table assertions that Deephaven automatically imports into the query language. [Query strings](../../../../how-to-guides/query-string-overview.md) can use them without an import statement or a package name. For the Java types that table columns hold, see [Data types in Deephaven and Python](../../../../how-to-guides/data-types.md).

Each table on this page has these columns:

- **Type**: `FUNCTION` entries are static methods that a query string calls by name alone, such as `castInt(X)`. `CLASS` entries are classes that a query string names without their package, such as `TypeUtils.unbox(X)`.
- **Name**: The function or class name.
- **Signature**: For a `FUNCTION`, the return type followed by the parameter types, linked to the Javadoc. For a `CLASS`, a link to the class Javadoc.
- **Description**: What the function or class does.

For example, the signature `int[](LongVector, boolean)` takes a [`LongVector`](/core/javadoc/io/deephaven/vector/LongVector.html) and a `boolean` and returns an `int[]`. A parameter written as `byte...` accepts an array or a comma-separated list of values.

## Casting functions

`castInt` converts a `byte`, `short`, `int`, or `long` value to an `int`, and `castLong` converts the same types to a `long`. `castDouble` converts those types and also `float` and `double` values to a `double`. Each function also accepts an array or [vector](../../../../conceptual/arrays-vs-vectors.md) of those types and returns an array. They differ from a Java cast in two ways:

- A null input returns the target type's [null value](../../types/nulls.md), such as [`NULL_INT`](./constants.md). A null array or vector returns `null`.
- The overloads without a `boolean` argument check fidelity. They throw [`Cast.CastDoesNotPreserveValue`](/core/javadoc/io/deephaven/function/Cast.CastDoesNotPreserveValue.html) if the result cannot represent the input value. Passing `false` as the `boolean` argument skips the check, and passing `true` is the same as omitting it.

Only casts from `long` values can fail the fidelity check:

- `castInt` throws when a `long` value is outside the `int` range or equals [`NULL_INT`](./constants.md).
- `castDouble` throws when the magnitude of a `long` value is greater than 2<sup>53</sup> (9,007,199,254,740,992), beyond which a `double` cannot represent every integer.

The following example casts a `long` column with [`update`](../../../table-operations/select/update.md). The null value in `LongValue` becomes a null in both new columns:

```python order=result,source
from deephaven import new_table
from deephaven.column import long_col
from deephaven.constants import NULL_LONG

source = new_table([long_col("LongValue", [1, 2_000_000_000, NULL_LONG, -7])])

result = source.update(
    ["IntValue = castInt(LongValue)", "DoubleValue = castDouble(LongValue)"]
)
```

If `LongValue` held a value outside the `int` range, `castInt(LongValue)` would throw [`Cast.CastDoesNotPreserveValue`](/core/javadoc/io/deephaven/function/Cast.CastDoesNotPreserveValue.html). Passing `false` as the second argument skips the fidelity check and returns the result of a Java `(int)` cast, which keeps only the low 32 bits. In the following example, `castInt` turns 3,000,000,000 into -1,294,967,296:

```python order=result
from deephaven import new_table
from deephaven.column import long_col

source = new_table([long_col("BigValue", [3_000_000_000])])

result = source.update("IntValue = castInt(BigValue, false)")
```

The following table lists every `castDouble`, `castInt`, and `castLong` overload.

| Type     | Name       | Signature                                                                                                                                                     | Description                                                                                    |
| -------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| FUNCTION | castDouble | [double\(byte\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(byte))                                                          | Casts a value to a `double`.                                                                   |
| FUNCTION | castDouble | [double\(byte, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(byte,boolean))                                         | Casts a value to a `double`. The `boolean` argument turns the fidelity check on or off.        |
| FUNCTION | castDouble | [double\(double\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(double))                                                      | Casts a value to a `double`.                                                                   |
| FUNCTION | castDouble | [double\(double, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(double,boolean))                                     | Casts a value to a `double`. The `boolean` argument turns the fidelity check on or off.        |
| FUNCTION | castDouble | [double\(float\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(float))                                                        | Casts a value to a `double`.                                                                   |
| FUNCTION | castDouble | [double\(float, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(float,boolean))                                       | Casts a value to a `double`. The `boolean` argument turns the fidelity check on or off.        |
| FUNCTION | castDouble | [double\(int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(int))                                                            | Casts a value to a `double`.                                                                   |
| FUNCTION | castDouble | [double\(int, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(int,boolean))                                           | Casts a value to a `double`. The `boolean` argument turns the fidelity check on or off.        |
| FUNCTION | castDouble | [double\(long\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(long))                                                          | Casts a value to a `double`.                                                                   |
| FUNCTION | castDouble | [double\(long, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(long,boolean))                                         | Casts a value to a `double`. The `boolean` argument turns the fidelity check on or off.        |
| FUNCTION | castDouble | [double\(short\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(short))                                                        | Casts a value to a `double`.                                                                   |
| FUNCTION | castDouble | [double\(short, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(short,boolean))                                       | Casts a value to a `double`. The `boolean` argument turns the fidelity check on or off.        |
| FUNCTION | castDouble | [double\[\]\(ByteVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.ByteVector))                      | Casts a vector to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(ByteVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.ByteVector,boolean))     | Casts a vector to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(DoubleVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.DoubleVector))                  | Casts a vector to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(DoubleVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.DoubleVector,boolean)) | Casts a vector to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(FloatVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.FloatVector))                    | Casts a vector to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(FloatVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.FloatVector,boolean))   | Casts a vector to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(IntVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.IntVector))                        | Casts a vector to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(IntVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.IntVector,boolean))       | Casts a vector to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(LongVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.LongVector))                      | Casts a vector to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(LongVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.LongVector,boolean))     | Casts a vector to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(ShortVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.ShortVector))                    | Casts a vector to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(ShortVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(io.deephaven.vector.ShortVector,boolean))   | Casts a vector to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(byte...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(byte...))                                                | Casts an array to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(byte\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(byte[],boolean))                               | Casts an array to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(double...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(double...))                                            | Casts an array to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(double\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(double[],boolean))                           | Casts an array to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(float...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(float...))                                              | Casts an array to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(float\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(float[],boolean))                             | Casts an array to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(int...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(int...))                                                  | Casts an array to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(int\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(int[],boolean))                                 | Casts an array to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(long...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(long...))                                                | Casts an array to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(long\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(long[],boolean))                               | Casts an array to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castDouble | [double\[\]\(short...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(short...))                                              | Casts an array to a `double` array.                                                            |
| FUNCTION | castDouble | [double\[\]\(short\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castDouble(short[],boolean))                             | Casts an array to a `double` array. The `boolean` argument turns the fidelity check on or off. |
| FUNCTION | castInt    | [int\(byte\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(byte))                                                                | Casts a value to an `int`.                                                                     |
| FUNCTION | castInt    | [int\(byte, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(byte,boolean))                                               | Casts a value to an `int`. The `boolean` argument turns the fidelity check on or off.          |
| FUNCTION | castInt    | [int\(int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(int))                                                                  | Casts a value to an `int`.                                                                     |
| FUNCTION | castInt    | [int\(int, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(int,boolean))                                                 | Casts a value to an `int`. The `boolean` argument turns the fidelity check on or off.          |
| FUNCTION | castInt    | [int\(long\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(long))                                                                | Casts a value to an `int`.                                                                     |
| FUNCTION | castInt    | [int\(long, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(long,boolean))                                               | Casts a value to an `int`. The `boolean` argument turns the fidelity check on or off.          |
| FUNCTION | castInt    | [int\(short\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(short))                                                              | Casts a value to an `int`.                                                                     |
| FUNCTION | castInt    | [int\(short, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(short,boolean))                                             | Casts a value to an `int`. The `boolean` argument turns the fidelity check on or off.          |
| FUNCTION | castInt    | [int\[\]\(ByteVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(io.deephaven.vector.ByteVector))                            | Casts a vector to an `int` array.                                                              |
| FUNCTION | castInt    | [int\[\]\(ByteVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(io.deephaven.vector.ByteVector,boolean))           | Casts a vector to an `int` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castInt    | [int\[\]\(IntVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(io.deephaven.vector.IntVector))                              | Casts a vector to an `int` array.                                                              |
| FUNCTION | castInt    | [int\[\]\(IntVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(io.deephaven.vector.IntVector,boolean))             | Casts a vector to an `int` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castInt    | [int\[\]\(LongVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(io.deephaven.vector.LongVector))                            | Casts a vector to an `int` array.                                                              |
| FUNCTION | castInt    | [int\[\]\(LongVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(io.deephaven.vector.LongVector,boolean))           | Casts a vector to an `int` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castInt    | [int\[\]\(ShortVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(io.deephaven.vector.ShortVector))                          | Casts a vector to an `int` array.                                                              |
| FUNCTION | castInt    | [int\[\]\(ShortVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(io.deephaven.vector.ShortVector,boolean))         | Casts a vector to an `int` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castInt    | [int\[\]\(byte...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(byte...))                                                      | Casts an array to an `int` array.                                                              |
| FUNCTION | castInt    | [int\[\]\(byte\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(byte[],boolean))                                     | Casts an array to an `int` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castInt    | [int\[\]\(int...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(int...))                                                        | Casts an array to an `int` array.                                                              |
| FUNCTION | castInt    | [int\[\]\(int\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(int[],boolean))                                       | Casts an array to an `int` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castInt    | [int\[\]\(long...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(long...))                                                      | Casts an array to an `int` array.                                                              |
| FUNCTION | castInt    | [int\[\]\(long\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(long[],boolean))                                     | Casts an array to an `int` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castInt    | [int\[\]\(short...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(short...))                                                    | Casts an array to an `int` array.                                                              |
| FUNCTION | castInt    | [int\[\]\(short\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castInt(short[],boolean))                                   | Casts an array to an `int` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castLong   | [long\(byte\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(byte))                                                              | Casts a value to a `long`.                                                                     |
| FUNCTION | castLong   | [long\(byte, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(byte,boolean))                                             | Casts a value to a `long`. The `boolean` argument turns the fidelity check on or off.          |
| FUNCTION | castLong   | [long\(int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(int))                                                                | Casts a value to a `long`.                                                                     |
| FUNCTION | castLong   | [long\(int, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(int,boolean))                                               | Casts a value to a `long`. The `boolean` argument turns the fidelity check on or off.          |
| FUNCTION | castLong   | [long\(long\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(long))                                                              | Casts a value to a `long`.                                                                     |
| FUNCTION | castLong   | [long\(long, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(long,boolean))                                             | Casts a value to a `long`. The `boolean` argument turns the fidelity check on or off.          |
| FUNCTION | castLong   | [long\(short\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(short))                                                            | Casts a value to a `long`.                                                                     |
| FUNCTION | castLong   | [long\(short, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(short,boolean))                                           | Casts a value to a `long`. The `boolean` argument turns the fidelity check on or off.          |
| FUNCTION | castLong   | [long\[\]\(ByteVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(io.deephaven.vector.ByteVector))                          | Casts a vector to a `long` array.                                                              |
| FUNCTION | castLong   | [long\[\]\(ByteVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(io.deephaven.vector.ByteVector,boolean))         | Casts a vector to a `long` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castLong   | [long\[\]\(IntVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(io.deephaven.vector.IntVector))                            | Casts a vector to a `long` array.                                                              |
| FUNCTION | castLong   | [long\[\]\(IntVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(io.deephaven.vector.IntVector,boolean))           | Casts a vector to a `long` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castLong   | [long\[\]\(LongVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(io.deephaven.vector.LongVector))                          | Casts a vector to a `long` array.                                                              |
| FUNCTION | castLong   | [long\[\]\(LongVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(io.deephaven.vector.LongVector,boolean))         | Casts a vector to a `long` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castLong   | [long\[\]\(ShortVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(io.deephaven.vector.ShortVector))                        | Casts a vector to a `long` array.                                                              |
| FUNCTION | castLong   | [long\[\]\(ShortVector, boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(io.deephaven.vector.ShortVector,boolean))       | Casts a vector to a `long` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castLong   | [long\[\]\(byte...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(byte...))                                                    | Casts an array to a `long` array.                                                              |
| FUNCTION | castLong   | [long\[\]\(byte\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(byte[],boolean))                                   | Casts an array to a `long` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castLong   | [long\[\]\(int...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(int...))                                                      | Casts an array to a `long` array.                                                              |
| FUNCTION | castLong   | [long\[\]\(int\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(int[],boolean))                                     | Casts an array to a `long` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castLong   | [long\[\]\(long...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(long...))                                                    | Casts an array to a `long` array.                                                              |
| FUNCTION | castLong   | [long\[\]\(long\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(long[],boolean))                                   | Casts an array to a `long` array. The `boolean` argument turns the fidelity check on or off.   |
| FUNCTION | castLong   | [long\[\]\(short...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(short...))                                                  | Casts an array to a `long` array.                                                              |
| FUNCTION | castLong   | [long\[\]\(short\[\], boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Cast.html#castLong(short[],boolean))                                 | Casts an array to a `long` array. The `boolean` argument turns the fidelity check on or off.   |

## Type and array utility classes

A [query string](../../../../how-to-guides/query-string-overview.md) calls the static methods of these classes as `ClassName.method(...)`.

| Type  | Name              | Signature                                                                               | Description                                                                                                                                          |
| ----- | ----------------- | --------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| CLASS | ArrayTypeUtils    | [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/util/type/ArrayTypeUtils.html) | Provides static methods for working with arrays of any element type.                                                                                 |
| CLASS | TypeUtils         | [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/util/type/TypeUtils.html)      | Provides static methods for boxing and unboxing values, inspecting primitive and boxed types, and converting primitive arrays between element types. |
| CLASS | VectorConversions | [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/vector/VectorConversions.html) | Provides static methods for converting vectors to Java arrays.                                                                                       |

## Compressed strings

A `CompressedString` stores a string as an immutable ISO-8859-1 (Latin-1) `byte[]`, one byte per character. A query string converts a `String` to a `CompressedString` with `compress(X)`, which replaces characters outside ISO-8859-1 with `?`. A null `String` causes a `NullPointerException`.

| Type     | Name             | Signature                                                                                                                                       | Description                                                         |
| -------- | ---------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| CLASS    | CompressedString | [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/base/string/cache/CompressedString.html)                                               | Implements `CharSequence` and provides the common `String` methods. |
| FUNCTION | compress         | [CompressedString\(String\)](https://deephaven.io/core/javadoc/io/deephaven/base/string/cache/CompressedString.html#compress(java.lang.String)) | Converts a `String` to a `CompressedString`.                        |

## Table assertions

`assertSorted` checks that a table is sorted by one column and returns a table that records that sort order. It throws an exception if the table is not sorted.

The recorded order has two effects:

- [Range](../../../../how-to-guides/filters.md#range-filters) filters and case-sensitive [match](../../../../how-to-guides/filters.md#match-filters) filters on that column use binary search instead of a linear scan.
- If the table is [refreshing](../../../../conceptual/table-types.md), Deephaven checks the order again on each update.

The Java [`SortingOrder`](/core/javadoc/io/deephaven/engine/table/impl/SortingOrder.html) argument, `Ascending` or `Descending`, gives the expected order.

Because `assertSorted` takes and returns a table, Python code calls the [`assert_sorted`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.assert_sorted) table method rather than using `assertSorted` in a [query string](../../../../how-to-guides/query-string-overview.md). [`assert_sorted`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.assert_sorted) applies the same assertion and takes the order as a [`SortDirection`](/core/pydoc/code/deephaven.table.html#deephaven.table.SortDirection) (default `SortDirection.ASCENDING`) instead of a [`SortingOrder`](/core/javadoc/io/deephaven/engine/table/impl/SortingOrder.html). For examples, see [Asserting sorted column metadata](../../../../how-to-guides/predicate-pushdown.md#asserting-sorted-column-metadata).

| Type     | Name         | Signature                                                                                                                                                                                                                                                                | Description                                                                                                                                                            |
| -------- | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| FUNCTION | assertSorted | [Table\(String, Table, String, SortingOrder\)](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/verify/TableAssertions.html#assertSorted(java.lang.String,io.deephaven.engine.table.Table,java.lang.String,io.deephaven.engine.table.impl.SortingOrder)) | Asserts that the table is sorted by the given column. The first `String` argument is an optional description included in the exception message if the assertion fails. |
| FUNCTION | assertSorted | [Table\(Table, String, SortingOrder\)](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/verify/TableAssertions.html#assertSorted(io.deephaven.engine.table.Table,java.lang.String,io.deephaven.engine.table.impl.SortingOrder))                          | Asserts that the table is sorted by the given column.                                                                                                                  |

## Related documentation

- [Arrays vs vectors](../../../../conceptual/arrays-vs-vectors.md)
- [Table types](../../../../conceptual/table-types.md)
- [Casting](../../../../how-to-guides/casting.md)
- [Data types in Deephaven and Python](../../../../how-to-guides/data-types.md)
- [Filters](../../../../how-to-guides/filters.md)
- [Predicate pushdown filtering](../../../../how-to-guides/predicate-pushdown.md)
- [An overview of query strings](../../../../how-to-guides/query-string-overview.md)
- [Built-in query language functions](../../../../how-to-guides/built-in-functions.md)
- [Auto-imported functions](./index.md)
- [Constants](./constants.md)
- [`new_table`](../../../table-operations/create/newTable.md)
- [`long_col`](../../../table-operations/create/longCol.md)
- [Nulls](../../types/nulls.md)
- [`update`](../../../table-operations/select/update.md)
- [`assert_sorted` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.assert_sorted)
- [`ArrayTypeUtils` Javadoc](/core/javadoc/io/deephaven/util/type/ArrayTypeUtils.html)
- [`Cast` Javadoc](/core/javadoc/io/deephaven/function/Cast.html)
- [`CompressedString` Javadoc](/core/javadoc/io/deephaven/base/string/cache/CompressedString.html)
- [`SortingOrder` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/SortingOrder.html)
- [`TableAssertions` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/verify/TableAssertions.html)
- [`TypeUtils` Javadoc](/core/javadoc/io/deephaven/util/type/TypeUtils.html)
- [`VectorConversions` Javadoc](/core/javadoc/io/deephaven/vector/VectorConversions.html)
