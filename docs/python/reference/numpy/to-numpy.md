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
to_numpy(table: Table, cols: list[str] | None = None) -> numpy.ndarray
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The source table to convert to a `numpy.ndarray`.

</Param>
<Param name="cols" type="list[str] | None" optional>

The names of columns in the source table to be included in the result. The default is `None`, which includes all columns.

</Param>
</ParamTable>

## Returns

A `numpy.ndarray` with one column per selected table column. Nulls in primitive numeric (`byte`, `short`, `int`, `long`, `float`, and `double`), `char`, and Boolean columns keep their [Deephaven null](../query-language/types/nulls.md) values; to convert them to `numpy.nan`, use [`dh_null_to_nan`](./dh-null-to-nan.md). A null `String` becomes the text `"None"`, a null `Instant` becomes `NaT`, and a null in an object column, such as a `BigDecimal` column, becomes `None`.

`to_numpy` raises an error when a `Boolean` or `String` column holds a [null](../query-language/types/nulls.md), because NumPy `bool` and `str` arrays have no null value. Filter out the nulls with [`where`](../table-operations/filter/where.md) first, or use [`to_pandas`](../pandas/to-pandas.md) to keep them.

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

- [`dh_null_to_nan`](./dh-null-to-nan.md)
- [Pydoc](https://docs.deephaven.io/core/pydoc/code/deephaven.numpy.html#deephaven.numpy.to_numpy)
