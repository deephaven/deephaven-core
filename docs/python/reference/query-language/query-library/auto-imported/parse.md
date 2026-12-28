---
title: Parse functions
---

The parse functions convert strings to numeric and Boolean values inside [query strings](../../../../how-to-guides/query-string-overview.md). They are auto-imported, so a query string can call them by name, without a class or package prefix.

- A null string, or a null radix, returns the [null value](../../types/nulls.md) for the return type.
- A string that is not a valid number raises an error, and so does an integer that is out of range for the function. The unsigned functions accept values from 0 to the largest unsigned 32-bit or 64-bit integer. A radix outside the range 2 to 36 also raises an error.
- `parseDouble` and `parseFloat` accept a number that is out of range. A number that is too large becomes positive or negative infinity, and a number that is too close to zero becomes zero.
- `parseBoolean` returns `true` for `"true"` in any combination of uppercase and lowercase, and `false` for every other non-null string.

The two-argument functions take a radix, which is the base of the number in the string. The following example parses decimal numbers, hexadecimal numbers, and Booleans:

```python order=result,source
from deephaven import new_table
from deephaven.column import string_col

source = new_table(
    [
        string_col("Decimal", ["10", "-3", None]),
        string_col("Hex", ["ff", "1A", None]),
        string_col("Flag", ["TRUE", "yes", None]),
    ]
)

result = source.update(
    [
        "DecimalValue = parseInt(Decimal)",
        "HexValue = parseInt(Hex, 16)",
        "FlagValue = parseBoolean(Flag)",
    ]
)
```

## Functions

| Type     | Name              | Signature                                                                                                                         | Description                                                                                                                                                               |
| -------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| FUNCTION | parseBoolean      | [Boolean\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseBoolean(java.lang.String))            | Parses a string as a `Boolean`.                                                                                                                                           |
| FUNCTION | parseByte         | [byte\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseByte(java.lang.String))                  | Parses a decimal string as a `byte`.                                                                                                                                      |
| FUNCTION | parseByte         | [byte\(String, int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseByte(java.lang.String,int))         | Parses a string as a `byte` in the specified radix.                                                                                                                       |
| FUNCTION | parseDouble       | [double\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseDouble(java.lang.String))              | Parses a string as a `double`.                                                                                                                                            |
| FUNCTION | parseFloat        | [float\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseFloat(java.lang.String))                | Parses a string as a `float`.                                                                                                                                             |
| FUNCTION | parseInt          | [int\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseInt(java.lang.String))                    | Parses a decimal string as an `int`.                                                                                                                                      |
| FUNCTION | parseInt          | [int\(String, int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseInt(java.lang.String,int))           | Parses a string as an `int` in the specified radix.                                                                                                                       |
| FUNCTION | parseLong         | [long\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseLong(java.lang.String))                  | Parses a decimal string as a `long`.                                                                                                                                      |
| FUNCTION | parseLong         | [long\(String, int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseLong(java.lang.String,int))         | Parses a string as a `long` in the specified radix.                                                                                                                       |
| FUNCTION | parseShort        | [short\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseShort(java.lang.String))                | Parses a decimal string as a `short`.                                                                                                                                     |
| FUNCTION | parseShort        | [short\(String, int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseShort(java.lang.String,int))       | Parses a string as a `short` in the specified radix.                                                                                                                      |
| FUNCTION | parseUnsignedInt  | [int\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseUnsignedInt(java.lang.String))            | Parses a decimal string as an unsigned 32-bit integer and returns the bits as a signed `int`. Values above `2147483647` become null or negative.                          |
| FUNCTION | parseUnsignedInt  | [int\(String, int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseUnsignedInt(java.lang.String,int))   | Parses a string as an unsigned 32-bit integer in the specified radix and returns the bits as a signed `int`. Values above `2147483647` become null or negative.           |
| FUNCTION | parseUnsignedLong | [long\(String\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseUnsignedLong(java.lang.String))          | Parses a decimal string as an unsigned 64-bit integer and returns the bits as a signed `long`. Values above `9223372036854775807` become null or negative.                |
| FUNCTION | parseUnsignedLong | [long\(String, int\)](https://deephaven.io/core/javadoc/io/deephaven/function/Parse.html#parseUnsignedLong(java.lang.String,int)) | Parses a string as an unsigned 64-bit integer in the specified radix and returns the bits as a signed `long`. Values above `9223372036854775807` become null or negative. |

## Related documentation

- [An overview of query strings](../../../../how-to-guides/query-string-overview.md)
- [Built-in query language functions](../../../../how-to-guides/built-in-functions.md)
- [Auto-imported functions](./index.md)
- [Nulls](../../types/nulls.md)
