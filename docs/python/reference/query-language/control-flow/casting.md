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

`(String)` sets the type of a value that is already a string, such as a string from a Python variable, function, or method. Without a cast, such a value can produce a [`PyObject`](../../../how-to-guides/pyobjects.md) or `java.lang.Object` column. The full name, `java.lang.String`, is not necessary.

`(String)` does not convert a primitive value to a string. Use `String.valueOf` instead, as in `String.valueOf(X)`. For a null number, `String.valueOf` returns the reserved null value as text, such as `-2147483648` for an `int`. To keep nulls, use `isNull(X) ? null : String.valueOf(X)`. To convert a string to a number, use a [parse function](../query-library/auto-imported/parse.md), such as `parseInt`.

### Lists and arrays

Python lists and NumPy arrays are not Java arrays, and the query language works best with Java arrays. When a Python function returns a list or an array, a return [type hint](../../../how-to-guides/python-functions.md#array-return-values) such as `-> list[float]` makes Deephaven convert the result to a Java array, with no cast.

When the function has no type hint, it can return a Java array instead. Deephaven's [`deephaven.dtypes`](../../python/deephaven-python-types.md) module has an [`array`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array) function that converts a Python sequence to a Java array. A cast such as `(double[])` then sets the column type. An array cast does not convert a Python list by itself.

## Examples

### Widening conversion

A widening conversion changes a number to a type with a larger range, such as `int` to `long`. Operations on numbers can also widen the result without a cast.

In the following example, the cast widens the `int` variable [`i`](../variables/special-variables.md) to a `long`. `B` is a `double` column because [`sqrt`](../query-library/auto-imported/math.md) returns a `double`. `C` is a `double` column because dividing two whole numbers in a query string gives a `double`, unlike in Java. The [`meta_table`](../../table-operations/metadata/meta_table.md) table shows the column types:

```python order=result,source
from deephaven import empty_table

source = empty_table(10).update(
    formulas=["A = (long)i", "B = A * sqrt(2)", "C = A / 2"]
)

result = source.meta_table
```

### Narrowing conversion

A narrowing conversion changes a number to a type with a smaller range, which can lose information. The following example casts the largest and smallest values of each numeric type to every type:

```python order=numbers_max,numbers_min
from deephaven import new_table
from deephaven.column import double_col
from deephaven.constants import (
    MAX_BYTE,
    MAX_FINITE_DOUBLE,
    MAX_FINITE_FLOAT,
    MAX_INT,
    MAX_LONG,
    MAX_SHORT,
    MIN_BYTE,
    MIN_FINITE_DOUBLE,
    MIN_FINITE_FLOAT,
    MIN_INT,
    MIN_LONG,
    MIN_SHORT,
)

numbers_max = new_table(
    [
        double_col(
            "MaxNumbers",
            [
                MAX_FINITE_DOUBLE,
                MAX_FINITE_FLOAT,
                MAX_LONG,
                MAX_INT,
                MAX_SHORT,
                MAX_BYTE,
            ],
        )
    ]
).view(
    formulas=[
        "DoubleMax = MaxNumbers",
        "FloatMax = (float)MaxNumbers",
        "LongMax = (long)MaxNumbers",
        "IntMax = (int)MaxNumbers",
        "ShortMax = (short)MaxNumbers",
        "ByteMax = (byte)MaxNumbers",
    ]
)

numbers_min = new_table(
    [
        double_col(
            "MinNumbers",
            [
                MIN_FINITE_DOUBLE,
                MIN_FINITE_FLOAT,
                MIN_LONG,
                MIN_INT,
                MIN_SHORT,
                MIN_BYTE,
            ],
        )
    ]
).view(
    formulas=[
        "DoubleMin = MinNumbers",
        "FloatMin = (float)MinNumbers",
        "LongMin = (long)MinNumbers",
        "IntMin = (int)MinNumbers",
        "ShortMin = (short)MinNumbers",
        "ByteMin = (byte)MinNumbers",
    ]
)
```

The results show the conversion rules:

- In `numbers_max`, the largest `double` becomes infinity as a `float`. Values too large for `long` and `int` become the maximum of those types, while the `short` and `byte` results wrap around to unrelated numbers.
- In `numbers_min`, values too small for `long` and `int` become the lowest value of those types, which is their null value. The `MIN_LONG` row is also null as a `long`, because a `double` cannot store `MIN_LONG` exactly and rounds it to the null value.
- In both tables, the `int` limits are rounded in the `float` column, because a `float` has only about 7 significant digits.

### Cast to a string

In the following example, `colors` is a Python list of strings. Without a cast, the `NoCast` column has the type [`org.jpy.PyObject`](../../../how-to-guides/pyobjects.md). The cast makes `Color` a `java.lang.String` column. `Position` converts a number to a string with `String.valueOf`:

```python order=source,source_meta
from deephaven import empty_table

colors = ["Red", "Blue", "Green"]

source = empty_table(6).update(
    formulas=[
        "NoCast = colors[i % 3]",
        "Color = (String)colors[i % 3]",
        "Position = String.valueOf(i)",
    ]
)

source_meta = source.meta_table
```

### Cast arrays

In the following example, `create_list` has no return type hint, so the engine has no information about the Python values that the function returns. The `X` column has the type [`org.jpy.PyObject`](../../../how-to-guides/pyobjects.md), which many table operations do not support, including [`ungroup`](../../table-operations/group-and-aggregate/ungroup.md):

```python order=source,source_meta
from deephaven import empty_table
import random


def create_list(length):
    return [random.random() for _ in range(length)]


source = empty_table(5).update(["X = create_list(3)"])
source_meta = source.meta_table
```

A return [type hint](../../../how-to-guides/python-functions.md#array-return-values) is the simplest solution. Deephaven converts the list to a Java `double[]` array, and the table can be ungrouped with [`ungroup`](../../table-operations/group-and-aggregate/ungroup.md):

```python order=source,source_meta,result
from deephaven import empty_table
import random


def create_list(length) -> list[float]:
    return [random.random() for _ in range(length)]


source = empty_table(5).update(["X = create_list(3)"])
source_meta = source.meta_table

result = source.ungroup("X")
```

A cast alone does not convert a Python list. The following example fails with a `ClassCastException`:

```python should-fail
from deephaven import empty_table
import random


def create_list(length):
    return [random.random() for _ in range(length)]


source = empty_table(5).update(["X = (double[])create_list(3)"])
```

When the function has no type hint, use [`dtypes.array`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array) to return a Java array. The `(double[])` cast then sets the column type:

```python order=source,source_meta
from deephaven import dtypes as dht
from deephaven import empty_table
import random


def create_list(length):
    return dht.array(dtype=dht.double, seq=[random.random() for _ in range(length)])


source = empty_table(5).update(["X = (double[])create_list(3)"])
source_meta = source.meta_table
```

## Related documentation

- [The Python-Java boundary](../../../conceptual/python-java-boundary.md)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Casting how-to guide](../../../how-to-guides/casting.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Filters](../../../how-to-guides/filters.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [Handle PyObjects in tables](../../../how-to-guides/pyobjects.md)
- [Operators](../../../how-to-guides/operators.md)
- [Python functions in query strings](../../../how-to-guides/python-functions.md)
- [Select and create columns](../../../how-to-guides/use-select-view-update.md)
- [Auto-imported functions](../query-library/auto-imported/index.md)
- [Math functions](../query-library/auto-imported/math.md)
- [Parse functions](../query-library/auto-imported/parse.md)
- [NaNs](../types/NaNs.md)
- [Nulls](../types/nulls.md)
- [Special variables and constants](../variables/special-variables.md)
- [Strings](../types/strings.md)
- [Python data types](../../python/deephaven-python-types.md)
- [`double_col`](../../table-operations/create/doubleCol.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`meta_table`](../../table-operations/metadata/meta_table.md)
- [`new_table`](../../table-operations/create/newTable.md)
- [`ungroup`](../../table-operations/group-and-aggregate/ungroup.md)
- [`update`](../../table-operations/select/update.md)
- [`view`](../../table-operations/select/view.md)
- [`deephaven.dtypes` Pydoc](/core/pydoc/code/deephaven.dtypes.html)
- [`dtypes.array` Pydoc](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array)
- [`deephaven.constants` Pydoc](/core/pydoc/code/deephaven.constants.html)
