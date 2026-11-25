---
title: to_numpy
---

The `to_numpy` method produces a NumPy array from a table.

> [!CAUTION]
> `to_numpy` copies the _entire_ source table into memory. For large tables, consider limiting table size before using `to_numpy`.

> [!IMPORTANT]
> All of the columns in the table must have the same type. If the table contains columns with different types, `to_numpy` will raise an exception.

## Syntax

```python syntax
to_numpy(table: Table, cols: list[str] | None = None, bool_str_null_as_none: bool = False) -> numpy.ndarray
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The source table to convert to a `numpy.ndarray`.

</Param>
<Param name="cols" type="list[str] | None" optional>

The names of columns in the source table to be included in the result. The default is `None`, which includes all columns.

</Param>
<Param name="bool_str_null_as_none" type="bool" Optional>

Whether `Boolean` and `String` columns become `object` arrays that hold `None` for a [null](../query-language/types/nulls.md). The default is `False`, which means a null `Boolean` reads as `True` and a null `String` reads as the string `"None"`. Other columns aren't affected.

</Param>
</ParamTable>

## Returns

A `numpy.ndarray` from the given Java array and the Table column definition.

## Examples

In the following example, we create a basic Deephaven table and convert it to a `numpy.ndarray`, then print the result.

```python order=source
from deephaven import empty_table
from deephaven.numpy import to_numpy

source = empty_table(10).update(["X = i", "Y = i * 2"])

np_result = to_numpy(source)

print(np_result)
```

## Related documentation

- [Pydoc](https://docs.deephaven.io/core/pydoc/code/deephaven.numpy.html#deephaven.numpy.to_numpy)
