---
title: Casting
---

Casting converts a value from one data type to another. In the Deephaven Query Language (DQL), a cast in a [formula](../../../how-to-guides/formulas.md) sets the data type of the resulting column, so that later operations receive the type they need. This page lists the cast syntax and conversion rules. For common scenarios, see the [Casting how-to guide](../../../how-to-guides/casting.md).

## Syntax

```syntax
(type)value
```

- `type` - the type to convert to: a primitive type, an array type such as `double[]`, or an object type such as `String`.
- `value` - the literal, column, variable, or expression to convert.

## Usage

### Numeric types

A cast converts a value of any of the following types to any other:

| Type     | Bytes | Description                                                    | Range of non-null values                                |
| -------- | ----- | -------------------------------------------------------------- | ------------------------------------------------------- |
| `byte`   | 1     | signed whole numbers                                           | -127 to 127                                             |
| `short`  | 2     | signed whole numbers                                           | -32,767 to 32,767                                       |
| `int`    | 4     | signed whole numbers                                           | -2,147,483,647 to 2,147,483,647                         |
| `long`   | 8     | signed whole numbers                                           | -9,223,372,036,854,775,807 to 9,223,372,036,854,775,807 |
| `float`  | 4     | signed floating-point numbers with about 7 significant digits  | about -3.4E38 to 3.4E38                                 |
| `double` | 8     | signed floating-point numbers with about 15 significant digits | about -1.8E308 to 1.8E308                               |
| `char`   | 2     | single characters, as UTF-16 code units                        | 0 to 65,534                                             |

Each type reserves one value outside its range as its [null](../types/nulls.md) value.

Formulas are [Java](https://docs.oracle.com/javase/specs/jls/se17/html/jls-5.html#jls-5.5) expressions with some extra features. Numeric casts follow the Java rules, with one difference: a cast from a null value gives the null value of the target type.

- A cast from a whole number to a narrower whole-number type keeps only the lowest bytes, so an out-of-range value wraps around. For example, `(byte)300` is `44`.
- A cast from a floating-point number to a whole-number type drops the fraction. For example, `(int)3.9` is `3`. A [NaN](../types/NaNs.md) becomes `0`.
- A cast from a floating-point number to `int` or `long` turns an out-of-range value into the closest limit of that type. A cast to `short`, `byte`, or `char` converts to `int` first and then wraps around.
- A cast from a `double` outside the range of `float` gives positive or negative infinity.

> [!CAUTION]
> A cast can produce [null](../types/nulls.md) from a non-null value. This happens when the result equals the null value of the target type, as in `(byte)128`. If the data is near the limits of a type, use a type with a larger range.

### Strings

`(String)` sets the type of a value that is already a string, such as a string that a [Groovy closure](../../../how-to-guides/groovy-closures.md) returns. Without a cast, such a value can produce a `java.lang.Object` column. The full name, `java.lang.String`, is not necessary.

`(String)` does not convert a primitive value to a string. Use `String.valueOf` instead, as in `String.valueOf(X)`. For a null number, `String.valueOf` returns the reserved null value as text, such as `-2147483648` for an `int`. To keep nulls, use `isNull(X) ? null : String.valueOf(X)`. To convert a string to a number, use a [parse function](../query-library/auto-imported/parse.md), such as `parseInt`.

## Examples

### Widening conversion

A widening conversion changes a number to a type with a larger range, such as `int` to `long`. Operations on numbers can also widen the result without a cast.

In the following example, the cast widens the `int` variable [`i`](../variables/special-variables.md) to a `long`. `B` is a `double` column because [`sqrt`](../query-library/auto-imported/math.md) returns a `double`. `C` is a `double` column because dividing two whole numbers in a query string gives a `double`, unlike in Java. The [`meta`](../../table-operations/metadata/meta.md) table shows the column types:

```groovy order=source,result
source = emptyTable(10).update("A = (long)i", "B = A * sqrt(2)", "C = A / 2")

result = source.meta()
```

### Narrowing conversion

A narrowing conversion changes a number to a type with a smaller range, which can lose information. The following example casts the largest and smallest values of each numeric type to every type:

```groovy order=numbersMax,numbersMin
numbersMax = newTable(
    doubleCol("MaxNumbers", MAX_FINITE_DOUBLE, MAX_FINITE_FLOAT, MAX_LONG, MAX_INT, MAX_SHORT, MAX_BYTE)
).view(
    "DoubleMax = MaxNumbers",
    "FloatMax = (float)MaxNumbers",
    "LongMax = (long)MaxNumbers",
    "IntMax = (int)MaxNumbers",
    "ShortMax = (short)MaxNumbers",
    "ByteMax = (byte)MaxNumbers",
)

numbersMin = newTable(
    doubleCol("MinNumbers", MIN_FINITE_DOUBLE, MIN_FINITE_FLOAT, MIN_LONG, MIN_INT, MIN_SHORT, MIN_BYTE)
).view(
    "DoubleMin = MinNumbers",
    "FloatMin = (float)MinNumbers",
    "LongMin = (long)MinNumbers",
    "IntMin = (int)MinNumbers",
    "ShortMin = (short)MinNumbers",
    "ByteMin = (byte)MinNumbers",
)
```

The results show the conversion rules:

- In `numbersMax`, the largest `double` becomes infinity as a `float`. Values too large for `long` and `int` become the maximum of those types, while the `short` and `byte` results wrap around to unrelated numbers.
- In `numbersMin`, values too small for `long` and `int` become the lowest value of those types, which is their null value. The `MIN_LONG` row is also null as a `long`, because a `double` cannot store `MIN_LONG` exactly and rounds it to the null value.
- In both tables, the `int` limits are rounded in the `float` column, because a `float` has only about 7 significant digits.

### Cast to a string

In the following example, `getColor` is a [Groovy closure](../../../how-to-guides/groovy-closures.md) that returns a string. Without a cast, the `NoCast` column has the type `java.lang.Object`. The cast makes `Color` a `java.lang.String` column. `Position` converts a number to a string with `String.valueOf`:

```groovy order=source,sourceMeta
colors = ["Red", "Blue", "Green"]
getColor = { int n -> colors[n] }

source = emptyTable(6).update(
    "NoCast = getColor(i % 3)",
    "Color = (String)getColor(i % 3)",
    "Position = String.valueOf(i)",
)

sourceMeta = source.meta()
```

## Related documentation

- [Access table metadata](../../../how-to-guides/metadata.md)
- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Casting how-to guide](../../../how-to-guides/casting.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Filters](../../../how-to-guides/filters.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [Groovy closures in queries](../../../how-to-guides/groovy-closures.md)
- [Operators](../../../how-to-guides/operators.md)
- [Select and create columns](../../../how-to-guides/use-select-view-update.md)
- [Auto-imported functions](../query-library/auto-imported/index.md)
- [Math functions](../query-library/auto-imported/math.md)
- [Parse functions](../query-library/auto-imported/parse.md)
- [NaNs](../types/NaNs.md)
- [Nulls](../types/nulls.md)
- [Special variables and constants](../variables/special-variables.md)
- [Strings](../types/strings.md)
- [Query language functions](../query-library/query-language-function-reference.md)
- [`doubleCol`](../../table-operations/create/doubleCol.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`meta`](../../table-operations/metadata/meta.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`update`](../../table-operations/select/update.md)
- [`view`](../../table-operations/select/view.md)
