---
title: Logic functions
---

The logic functions combine or negate Boolean values inside [query strings](../../../../how-to-guides/query-string-overview.md). They are auto-imported, so a query string can call them by name, without a class or package prefix.

- `and` returns `true` if every value is `true`. For an empty array, it returns `true`.
- `or` returns `true` if at least one value is `true`. For an empty array, it returns `false`.
- `not` returns an array that contains the negation of each value. Null elements stay null.

> [!IMPORTANT]
> `and` and `or` can raise an error if any element is null. For values that can be null, pass an array followed by the Boolean to use in place of null.

In the following example, column `B` contains a null, so the last formula passes an array and treats null as `false`:

```python order=result,source
from deephaven import new_table
from deephaven.column import bool_col

source = new_table(
    [
        bool_col("A", [True, True, True, False]),
        bool_col("B", [True, None, None, False]),
        bool_col("C", [True, True, False, False]),
    ]
)

result = source.update(
    [
        "BothTrue = and(A, C)",
        "EitherTrue = or(A, C)",
        "AllTrue = and(new Boolean[]{A, B, C}, false)",
    ]
)
```

In the second row, `A` and `C` are `true`, so `AllTrue` is `false` only because the null in `B` counts as `false`.

## Functions

| Type     | Name | Signature                                                                                                                                                      | Description                                                                                            |
| -------- | ---- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| FUNCTION | and  | [Boolean\(Boolean...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#and(java.lang.Boolean...))                                          | Returns `true` if every value is `true`.                                                               |
| FUNCTION | and  | [Boolean\(Boolean\[\], Boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#and(java.lang.Boolean[],java.lang.Boolean))               | Returns `true` if every value is `true`. The second argument is used in place of null elements.        |
| FUNCTION | and  | [Boolean\(ObjectVector\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#and(io.deephaven.vector.ObjectVector))                            | Returns `true` if every value is `true`.                                                               |
| FUNCTION | and  | [Boolean\(ObjectVector, Boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#and(io.deephaven.vector.ObjectVector,java.lang.Boolean)) | Returns `true` if every value is `true`. The second argument is used in place of null elements.        |
| FUNCTION | and  | [Boolean\(boolean...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#and(boolean...))                                                    | Returns `true` if every value is `true`.                                                               |
| FUNCTION | not  | [Boolean\[\]\(Boolean...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#not(java.lang.Boolean...))                                      | Returns an array that contains the negation of each value.                                             |
| FUNCTION | not  | [Boolean\[\]\(boolean...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#not(boolean...))                                                | Returns an array that contains the negation of each value.                                             |
| FUNCTION | or   | [Boolean\(Boolean...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#or(java.lang.Boolean...))                                           | Returns `true` if at least one value is `true`.                                                        |
| FUNCTION | or   | [Boolean\(Boolean\[\], Boolean\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#or(java.lang.Boolean[],java.lang.Boolean))                | Returns `true` if at least one value is `true`. The second argument is used in place of null elements. |
| FUNCTION | or   | [Boolean\(boolean...\)](https://deephaven.io/core/javadoc/io/deephaven/function/Logic.html#or(boolean...))                                                     | Returns `true` if at least one value is `true`.                                                        |

## Related documentation

- [An overview of query strings](../../../../how-to-guides/query-string-overview.md)
- [Built-in query language functions](../../../../how-to-guides/built-in-functions.md)
- [Null, NaN, and infinity values](../../../../how-to-guides/null-inf-nan.md)
- [Auto-imported functions](./index.md)
