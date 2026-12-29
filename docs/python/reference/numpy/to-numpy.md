---
title: to_numpy
---

The `to_numpy` function produces a NumPy array from a table.

> [!CAUTION]
> `to_numpy` copies every row of the converted columns into memory. If the table is [refreshing](../../conceptual/table-update-model.md), `to_numpy` first copies the whole table into a static [snapshot](../table-operations/snapshot/snapshot.md), and the `cols` parameter does not shrink that snapshot. For large tables, reduce the rows with [`where`](../table-operations/filter/where.md) or [`head`](../table-operations/filter/head.md) before calling `to_numpy`. For a refreshing table, also reduce the columns with [`view`](../table-operations/select/view.md) first.

> [!IMPORTANT]
> `to_numpy` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) in these cases, among others:
>
> - The `cols` parameter names a column that is not in the table.
> - The converted columns have different data types. Without `cols`, every column is converted.
> - A converted `Boolean` or `String` column contains a [null](../query-language/types/nulls.md). NumPy `bool` and `str` arrays have no null value.
>
> To convert columns of mixed types, pass `cols` with columns of one type, as the second [example](#examples) does. To convert a `Boolean` or `String` column that holds nulls, filter out the nulls with [`where`](../table-operations/filter/where.md) first, or use [`to_pandas`](../pandas/to-pandas.md), which keeps them as [missing values](../pandas/to-pandas.md#column-data-types-and-nulls) by default.

## Syntax

```python syntax
to_numpy(table: Table, cols: Sequence[str] | None = None) -> numpy.ndarray
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The source table to convert to a NumPy [`ndarray`](https://numpy.org/doc/stable/reference/generated/numpy.ndarray.html).

</Param>
<Param name="cols" type="Sequence[str] | None" optional>

The names of the source-table columns to include in the result. The default is `None`, which includes all columns. An empty sequence also includes all columns.

</Param>
</ParamTable>

## Returns

A two-dimensional NumPy [`ndarray`](https://numpy.org/doc/stable/reference/generated/numpy.ndarray.html) with one row per table row and one column per converted column. A single converted column still gives a two-dimensional array with one column; index it with `[:, 0]` for a one-dimensional array. The columns are in table order, or in the order given in `cols`. If the table is [refreshing](../../conceptual/table-update-model.md), the array holds the table's data at the time of the call and does not update when the table changes.

`to_numpy` does not convert [nulls](../query-language/types/nulls.md) to `numpy.nan`, as the [Handle nulls](../../how-to-guides/use-numpy.md#handle-nulls) example in the NumPy guide shows. How it handles a null depends on the column type:

- [Nulls](../query-language/types/nulls.md) in primitive columns appear as Deephaven's null constants.
- [Nulls](../query-language/types/nulls.md) in `Instant` columns appear as `NaT`.
- [Nulls](../query-language/types/nulls.md) in `Boolean` and `String` columns raise a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError), as described at the top of this page.
- [Nulls](../query-language/types/nulls.md) in other object columns appear as `None`.

To replace the [null constants](../query-language/types/nulls.md) in a primitive array with `numpy.nan`, use [`dh_null_to_nan`](./dh-null-to-nan.md) from [`deephaven.jcompat`](/core/pydoc/code/deephaven.jcompat.html). For integer and `char` arrays, call [`dh_null_to_nan`](./dh-null-to-nan.md) with `type_promotion=True`, which converts the array to `float64` before it replaces the nulls.

## Examples

The following example creates a Deephaven table, converts it to a NumPy [`ndarray`](https://numpy.org/doc/stable/reference/generated/numpy.ndarray.html), and prints the result.

```python order=:log,source
from deephaven import empty_table
from deephaven.numpy import to_numpy

source = empty_table(10).update(["X = i", "Y = i * 2"])

np_result = to_numpy(source)

print(np_result)
```

The following example converts only the `Y` and `X` columns of a table that also has a `String` column, `Parity`. Converting all three columns raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError), because their types differ. The columns appear in the order given in `cols`.

```python order=:log,source
from deephaven import empty_table
from deephaven.numpy import to_numpy

source = empty_table(10).update(
    ["X = i", "Y = i * 2", "Parity = (i % 2 == 0) ? `Even` : `Odd`"]
)

np_result = to_numpy(source, cols=["Y", "X"])

print(np_result)
```

## Related documentation

- [Incremental update model](../../conceptual/table-update-model.md)
- [Use NumPy in Deephaven queries](../../how-to-guides/use-numpy.md)
- [Nulls](../query-language/types/nulls.md)
- [`dh_null_to_nan`](./dh-null-to-nan.md)
- [`empty_table`](../table-operations/create/emptyTable.md)
- [`head`](../table-operations/filter/head.md)
- [`snapshot`](../table-operations/snapshot/snapshot.md)
- [`to_pandas`](../pandas/to-pandas.md)
- [`to_table`](./to-table.md)
- [`update`](../table-operations/select/update.md)
- [`view`](../table-operations/select/view.md)
- [`where`](../table-operations/filter/where.md)
- [Pydoc](/core/pydoc/code/deephaven.numpy.html#deephaven.numpy.to_numpy)
