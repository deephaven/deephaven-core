---
title: to_table
---

The `to_table` function creates a new table from a two-dimensional NumPy [`ndarray`](https://numpy.org/doc/stable/reference/generated/numpy.ndarray.html).

## Syntax

```python syntax
to_table(np_array: numpy.ndarray, cols: Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="np_array" type="numpy.ndarray">

The two-dimensional NumPy array to convert to a table. Each column of the array becomes a column in the result.

</Param>
<Param name="cols" type="Sequence[str]">

The names of the columns in the resulting table. This parameter _must_ have exactly as many column names as there are columns in the source NumPy array. If the counts differ, `to_table` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

`to_table` sanitizes each name, treating any character that is not a letter, digit, or underscore as invalid. It replaces each run of invalid characters inside the name with a single underscore, and drops invalid characters at the start or end of the name. For example, `Col 1` becomes `Col_1`. Sanitizing does not make every name valid. If a sanitized name starts with a digit, is empty, or is a reserved word such as `in` or `i`, `to_table` raises a `DHError`.

If two names are the same after sanitizing, `to_table` keeps only the last of those columns and does not raise an error. For example, `a.b` and `a b` both become `a_b`. Use names that stay distinct after sanitizing.

</Param>
</ParamTable>

## Returns

A new table containing the data from the NumPy array, with the sanitized column names from `cols`.

Every column gets the same type, which `to_table` takes from the array's `dtype` as follows:

| NumPy `dtype`                              | Column type                                                         |
| ------------------------------------------ | ------------------------------------------------------------------- |
| `int64`                                    | `long`                                                              |
| `int32`                                    | `int`                                                               |
| `int16`                                    | `short`                                                             |
| `int8`                                     | `byte`                                                              |
| `float64`                                  | `double`                                                            |
| `float32`                                  | `float`                                                             |
| `bool`                                     | `java.lang.Boolean`                                                 |
| `uint16`                                   | `char`                                                              |
| `str_`                                     | [`java.lang.String`](../query-language/types/strings.md)            |
| `datetime64`                               | [`java.time.Instant`](../query-language/types/date-time.md#instant) |
| Other dtypes, such as `uint32` or `object` | [`org.jpy.PyObject`](../../how-to-guides/pyobjects.md)              |

A `bytes_` array cannot be converted, and `to_table` raises a `DHError`.

`to_table` does not convert `NaN` to null, so a `NaN` in a `float32` or `float64` array stays `NaN` in the table. In any numeric column, a value equal to Deephaven's [null constant](../query-language/types/nulls.md) for that type — such as `NULL_LONG` in an `int64` array — becomes a null.

To create a table whose columns have different types, use the [pandas `to_table`](../pandas/to-table.md) on a DataFrame instead.

For more about these Java types, see [Data types in Deephaven and Python](../../how-to-guides/data-types.md#java-data-types).

## Examples

The following example creates a NumPy array and converts it to a table with `to_table`.

```python order=result
import numpy as np
from deephaven.numpy import to_table

source = np.array([[0, 1, 2], [3, 4, 5]])

result = to_table(source, cols=["Col1", "Col2", "Col3"])
```

For arrays with many columns, generate the column names programmatically. The following example names the columns `X0` through `X3`:

```python order=result
import numpy as np
from deephaven.numpy import to_table

source = np.arange(12).reshape(3, 4)

result = to_table(source, cols=[f"X{i}" for i in range(source.shape[1])])
```

The following example converts a `float32` array. Every column gets the `float` type, as the result's [`meta_table`](../table-operations/metadata/meta_table.md) shows. `to_table` also sanitizes the names `Col 1` and `Col 2` to `Col_1` and `Col_2`.

```python order=result,result_meta
import numpy as np
from deephaven.numpy import to_table

source = np.array([[0.5, 1.5], [2.5, 3.5]], dtype=np.float32)

result = to_table(source, cols=["Col 1", "Col 2"])
result_meta = result.meta_table
```

## Related documentation

- [Use NumPy in Deephaven queries](../../how-to-guides/use-numpy.md)
- [Data types in Deephaven and Python](../../how-to-guides/data-types.md)
- [Handle PyObjects in tables](../../how-to-guides/pyobjects.md)
- [Nulls](../query-language/types/nulls.md)
- [`meta_table`](../table-operations/metadata/meta_table.md)
- [`to_numpy`](./to-numpy.md)
- [`to_table` (pandas)](../pandas/to-table.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`to_table` Pydoc](/core/pydoc/code/deephaven.numpy.html#deephaven.numpy.to_table)
