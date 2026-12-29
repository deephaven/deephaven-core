---
title: Arrays
---

An array is an in-memory, ordered data structure that stores multiple elements of the same type.

Columns can hold Java arrays, such as `int[]`, or Deephaven vectors, implemented by [`Vector`](/core/javadoc/io/deephaven/vector/Vector.html) and its subinterfaces. Grouping operations and column array variables such as `X_` produce vectors. See [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md).

## Syntax

The `_` suffix on a column name gives the column array variable, which holds all of the column's values as a vector. Square brackets read one element by its position, starting at 0:

```syntax
Column_
Column_[index]
```

A vector has the following methods. The how-to guide covers [conversions between vectors and Java arrays](../../../how-to-guides/work-with-arrays.md#convert-between-java-arrays-and-vectors).

| Method                                                                                      | Returns                                                                                |
| ------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `get(index)`                                                                                | The element at `index`, the same as `[index]`.                                         |
| `size()`                                                                                    | The number of elements.                                                                |
| [`subVector(from, to)`](/core/javadoc/io/deephaven/vector/Vector.html#subVector(long,long)) | A vector of the elements from position `from`, inclusive, to position `to`, exclusive. |
| [`copyToArray()`](/core/javadoc/io/deephaven/vector/Vector.html#copyToArray())              | A new Java array of the elements.                                                      |

For a vector, a position outside the range of elements gives a [null](./nulls.md) value. For a Java array, it causes an error.

> [!NOTE]
> On [refreshing tables](../../../conceptual/table-types.md), the engine allows a column array variable only with a constant offset from the current row, such as `Column_[ii-1]`. Other uses — such as `Column_.size()` or a constant offset inside a function call, a cast, or a unary operator — throw an error, except on [blink tables](../../../conceptual/table-types.md#specialization-3-blink). See [Refreshing table restrictions](../variables/special-variables.md#refreshing-table-restrictions).

## Examples

### Access a column as an array

The following example uses the [special variable](../variables/special-variables.md) `ii` to read the previous row's value from the column array variable `Values_`. The first row has no previous row, so its `Change` value is null:

```python test-set=1 order=source,result
from deephaven import new_table
from deephaven.column import int_col

source = new_table([int_col("Values", [1, 3, 7])])

result = source.update(formulas=["Change = Values - Values_[ii-1]"])
```

The following example gets the number of values in the column with `size`:

```python test-set=1 order=result
result = source.update(formulas=["ValuesSize = Values_.size()"])
```

### Convert a column to a vector

The [`group_by`](../../table-operations/group-and-aggregate/groupBy.md) operation collects the values of each column into a vector. With no key columns, the result has a single row, which holds one vector for each column:

```python test-set=1 order=grouped
grouped = source.group_by()
```

`Values` is now a vector column, so formulas use brackets and vector methods directly on `Values`, without the `_` suffix. These formulas read only the current row, so they also work on refreshing tables:

```python test-set=1 order=result
result = grouped.update(formulas=["Length = Values.size()", "FirstElement = Values[0]"])
```

### Create a slice

The following example uses [`subVector`](/core/javadoc/io/deephaven/vector/Vector.html#subVector(long,long)) to create a slice for each row that holds the current value and the two values before it. The first two slices start before the first row, so they begin with null values. The [`avg`](../query-library/auto-imported/math.md), [`median`](../query-library/auto-imported/math.md), and [`sum`](../query-library/auto-imported/math.md) functions ignore null values:

```python order=source,result
from deephaven import new_table
from deephaven.column import double_col

source = new_table([double_col("X", [1.1, 2.2, 3.3, 4.4, 5.5, 6.6, 7.7, 8.8, 9.9])])

result = source.update(
    formulas=[
        "Slice = X_.subVector(i-2, i+1)",
        "RollingMean = avg(Slice)",
        "RollingMedian = median(Slice)",
        "RollingSum = sum(Slice)",
    ]
)
```

For rolling statistics, use [`update_by`](../../table-operations/update-by-operations/updateBy.md) instead. It also works on refreshing tables. See [Rolling aggregations](../../../how-to-guides/rolling-aggregations.md).

## Related documentation

- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [How to work with arrays](../../../how-to-guides/work-with-arrays.md)
- [Rolling aggregations](../../../how-to-guides/rolling-aggregations.md)
- [Single aggregation](../../../how-to-guides/dedicated-aggregations.md)
- [Math functions](../query-library/auto-imported/math.md)
- [Nulls](./nulls.md)
- [Special variables and constants](../variables/special-variables.md)
- [`double_col`](../../table-operations/create/doubleCol.md)
- [`group_by`](../../table-operations/group-and-aggregate/groupBy.md)
- [`int_col`](../../table-operations/create/intCol.md)
- [`new_table`](../../table-operations/create/newTable.md)
- [`update_by`](../../table-operations/update-by-operations/updateBy.md)
- [`update`](../../table-operations/select/update.md)
- [`Vector` Javadoc](/core/javadoc/io/deephaven/vector/Vector.html)
- [`dtypes.array` Pydoc](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.array)
