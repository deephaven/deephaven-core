---
title: not in
---

The `not in` [match filter](../../../how-to-guides/use-filters.md#match-filters) keeps rows whose column value does **not** equal any of the specified values.

## Syntax

```syntax
columnName not in valueList
```

- `columnName` - the column to filter on.
- `valueList` - the values to exclude. This supports:
  - A comma-separated list of values: `A not in X, Y, Z`. The filter keeps rows where the value in column `A` does not equal `X`, `Y`, or `Z`.
  - A Java array: `A not in X`, where `X` is a [query-scope](../../../how-to-guides/query-scope.md) variable. The filter keeps rows where `A` does not equal any element of the array.
  - A `java.util.Collection`: `A not in X`, where `X` is a [query-scope](../../../how-to-guides/query-scope.md) variable. A Python list works as a collection. The filter keeps rows where `A` does not equal any element of the collection.
  - Any other single value: `A not in X`. The filter keeps rows where `A` does not equal `X`.

Each value in a comma-separated list is a literal or a query-scope variable, not a column or an expression. [String](../types/strings.md) literals are enclosed in backticks. Other Python containers — such as tuples, sets, and NumPy arrays — do not work as a value list. Convert a tuple or set with `list`, and a NumPy array with its `tolist` method.

String comparisons are case-sensitive. To ignore capitalization, use [`icase not in`](./icase-not-in.md). Rows with [null](../types/nulls.md) in the column pass the filter unless the value list contains `null`. Unlike [`!=`](./not-equals.md), `not in` can exclude [NaN](../types/NaNs.md) values, as in `A not in NaN`.

## Examples

The examples on this page filter the following table:

```python test-set=1 order=source
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        int_col("Number", [NULL_INT, 2, 1, NULL_INT, 4, 5, 3]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
        int_col("Code", [12, 14, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)
```

The following example returns rows where `Color` is _not_ in a comma-separated list of values:

```python test-set=1 order=result
result = source.where(filters=["Color not in `blue`, `orange`"])
```

The following example returns rows where `Number` is _not_ in a Java array. [`dtypes.array`](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array) creates the Java array from a Python list:

```python test-set=1 order=result
from deephaven import dtypes

array = dtypes.array(dtypes.int32, [2, 4, 6])

result = source.where(filters=["Number not in array"])
```

The following example returns rows where `Number` is _not_ in one array _or_ `Code` is in another. [`where_one_of`](../../table-operations/filter/where-one-of.md) keeps rows that match at least one of its filters:

```python test-set=1 order=result
number_array = dtypes.array(dtypes.int32, [2, 4, 6])
code_array = dtypes.array(dtypes.int32, [10, 12, 14])

result = source.where_one_of(
    filters=["Number not in number_array", "Code in code_array"]
)
```

The following example returns rows where `Color` is _not_ in a Python list:

```python test-set=1 order=result
my_list = ["pink", "purple", "blue"]

result = source.where(filters=["Color not in my_list"])
```

## Related documentation

- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Null, NaN, and infinity values](../../../how-to-guides/null-inf-nan.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [equals (`=`)](./equals.md)
- [not equals (`!=`)](./not-equals.md)
- [`in`](./in.md)
- [`icase in`](./icase-in.md)
- [`icase not in`](./icase-not-in.md)
- [NaNs](../types/NaNs.md)
- [Nulls](../types/nulls.md)
- [Strings](../types/strings.md)
- [`int_col`](../../table-operations/create/intCol.md)
- [`new_table`](../../table-operations/create/newTable.md)
- [`string_col`](../../table-operations/create/stringCol.md)
- [`where_in`](../../table-operations/filter/where-in.md)
- [`where_not_in`](../../table-operations/filter/where-not-in.md)
- [`where_one_of`](../../table-operations/filter/where-one-of.md)
- [`where`](../../table-operations/filter/where.md)
- [`dtypes.array` Pydoc](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array)
- [`deephaven.constants` Pydoc](/core/pydoc/code/deephaven.constants.html)
