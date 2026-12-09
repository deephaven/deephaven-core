---
title: dh_null_to_nan
---

The `dh_null_to_nan` function converts [Deephaven primitive null values](../query-language/types/nulls.md) in the given NumPy array to `numpy.nan`. Deephaven represents a null in a primitive column with a reserved sentinel value of that type, such as [`NULL_INT`](../query-language/types/nulls.md).

`dh_null_to_nan` always converts `float32` and `float64` arrays. It converts `int8`, `int16`, `int32`, `int64`, `bool`, and `uint16` arrays only when `type_promotion` is `True`. [Returns](#returns) lists the result for every dtype.

`dh_null_to_nan` is in the [`deephaven.jcompat`](/core/pydoc/code/deephaven.jcompat.html) module: `from deephaven.jcompat import dh_null_to_nan`. Its input is typically an array that [`to_numpy`](./to-numpy.md) returns, or an array that a query passes to a [Python function](../../how-to-guides/python-functions.md) with a NumPy array type hint. [`to_pandas`](../pandas/to-pandas.md) converts nulls by default, so `dh_null_to_nan` is for NumPy arrays only.

## Syntax

```python syntax
dh_null_to_nan(
  np_array: numpy.ndarray,
  type_promotion: bool = False,
) -> numpy.ndarray
```

## Parameters

<ParamTable>
<Param name="np_array" type="numpy.ndarray">

The NumPy array to convert. If the argument is not a `numpy.ndarray`, `dh_null_to_nan` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
<Param name="type_promotion" type="bool" optional>

Whether to convert integer, Boolean, and character arrays to new `numpy.float64` arrays so their [Deephaven nulls](../query-language/types/nulls.md) can become `numpy.nan`. These arrays have the dtype `int8`, `int16`, `int32`, `int64`, `bool`, or `uint16`. A Deephaven `char` column becomes a `uint16` NumPy array. The default is `False`, which makes `dh_null_to_nan` raise a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) for those arrays.

</Param>
</ParamTable>

## Returns

A `numpy.ndarray`. `dh_null_to_nan` never modifies the input array. The result depends on the array's dtype:

- `float32` or `float64`: a new array of the same dtype, with [Deephaven nulls](../query-language/types/nulls.md) replaced by `numpy.nan`.
- `int8`, `int16`, `int32`, `int64`, or `uint16`: with `type_promotion=True`, a new `numpy.float64` array with [Deephaven nulls](../query-language/types/nulls.md) replaced by `numpy.nan`. With the default `type_promotion=False`, `dh_null_to_nan` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) instead.
- `bool`: the same `type_promotion` rule applies. With `type_promotion=True`, the result is a new one-dimensional `numpy.float64` array, even when the input array has more dimensions, with `False` as `0.0`, `True` as `1.0`, and [Deephaven nulls](../query-language/types/nulls.md) as `numpy.nan`. In a Boolean array from [`to_numpy`](./to-numpy.md), a null Boolean displays as `True` but keeps the Deephaven null marker, which `dh_null_to_nan` detects. A Boolean array that is not C-contiguous, such as a single column sliced from a 2D array, raises a `ValueError`; pass `numpy.ascontiguousarray(arr)` instead.
- Any other dtype, such as `object`, `uint32`, or a string dtype: the input array, unchanged.

## Examples

The following example creates a table whose `int` columns contain null values, converts it to a NumPy array with [`to_numpy`](./to-numpy.md), and then replaces the [Deephaven nulls](../query-language/types/nulls.md) with `numpy.nan`. Because the array holds integers, the call passes `type_promotion=True` and gets back a new `numpy.float64` array.

```python order=:log
from deephaven import new_table
from deephaven.column import int_col
from deephaven.constants import NULL_INT
from deephaven.numpy import to_numpy
from deephaven.jcompat import dh_null_to_nan

source = new_table(
    [int_col("Number1", [1, NULL_INT, 3]), int_col("Number2", [1, 2, NULL_INT])]
)

np_source = to_numpy(source)

np_nan = dh_null_to_nan(np_source, type_promotion=True)

print(np_source)
print(np_nan)
```

The first array shows the `NULL_INT` sentinel (`-2147483648`); the second shows it replaced by `nan` in a `float64` array.

The following example converts a Boolean column that contains a null. [`to_numpy`](./to-numpy.md) returns a two-dimensional `bool` array in which the null displays as `True`. With `type_promotion=True`, `dh_null_to_nan` returns a one-dimensional `numpy.float64` array with `nan` in place of the null.

```python order=:log
from deephaven import new_table
from deephaven.column import bool_col
from deephaven.numpy import to_numpy
from deephaven.jcompat import dh_null_to_nan

source = new_table([bool_col("Flag", [True, None, False])])

np_source = to_numpy(source)

np_nan = dh_null_to_nan(np_source, type_promotion=True)

print(np_source)
print(np_nan)
```

## Related documentation

- [How to use NumPy in Deephaven queries](../../how-to-guides/use-numpy.md)
- [Python functions in query strings](../../how-to-guides/python-functions.md)
- [`bool_col`](../table-operations/create/boolCol.md)
- [`int_col`](../table-operations/create/intCol.md)
- [`new_table`](../table-operations/create/newTable.md)
- [Nulls](../query-language/types/nulls.md)
- [`to_numpy`](./to-numpy.md)
- [`to_pandas`](../pandas/to-pandas.md)
- [`deephaven.jcompat` Pydoc](/core/pydoc/code/deephaven.jcompat.html)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`dh_null_to_nan` Pydoc](/core/pydoc/code/deephaven.jcompat.html#deephaven.jcompat.dh_null_to_nan)
