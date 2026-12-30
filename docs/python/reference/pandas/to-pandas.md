---
title: to_pandas
---

The `to_pandas` method converts a Deephaven table to a [`pandas.DataFrame`](https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.html). If the table is [ticking](../../conceptual/table-types.md#standard-streaming-tables), the DataFrame holds a [snapshot](../table-operations/snapshot/snapshot.md) of the table taken at the time of the call.

> [!CAUTION]
> `to_pandas` copies every row of the converted columns into memory, and with the default `dtype_backend` it needs room for more than one copy while the conversion runs. For large tables, limit the rows in the table before using this method, and use the `cols` parameter to convert only the needed columns.

## Syntax

```python syntax
to_pandas(
  table: Table,
  cols: list[str] | None = None,
  dtype_backend: str | None = "numpy_nullable",
  conv_null: bool = True
) -> pandas.DataFrame
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The source table to convert.

</Param>
<Param name="cols" type="list[str] | None" optional>

The source table columns to convert. If `None` or empty, `to_pandas` converts all columns. The exception is a table with a Barrage schema that omits some columns, when `dtype_backend` is `"numpy_nullable"` or `"pyarrow"`. See [Column data types and nulls](#column-data-types-and-nulls).

</Param>
<Param name="dtype_backend" type="str | None" optional>

The family of data types that the columns of the resulting DataFrame use. The default is `"numpy_nullable"`.

- `"numpy_nullable"` uses pandas nullable data types, such as `Int32` and `boolean`, for primitive numeric (`byte`, `short`, `int`, `long`, `float`, `double`), `char`, Boolean, and string columns.
- `"pyarrow"` uses [PyArrow](../../how-to-guides/pyarrow.md)-backed pandas data types for primitive numeric, `char`, Boolean, string, and `Instant` and `ZonedDateTime` ([date-time](../query-language/types/date-time.md)) columns.
- `None` builds each column from a NumPy array. Unless `conv_null` is `False`, primitive numeric, `char`, Boolean, and string columns still get pandas nullable data types.

`"pyarrow"` requires pandas 2.0.0 or later. With an older version of pandas, `to_pandas` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

For how nulls appear and when columns become `category` columns, see [Column data types and nulls](#column-data-types-and-nulls).

</Param>
<Param name="conv_null" type="bool" optional>

Whether to give primitive numeric, `char`, Boolean, and string columns pandas nullable data types and replace [Deephaven nulls](../query-language/types/nulls.md) with `pd.NA`. This parameter applies only when `dtype_backend` is `None`. The default is `True`. When `conv_null` is `True`, a `NaN` value in a `float` or `double` column also becomes `pd.NA`, so it cannot be told apart from a null, unless the pandas option `future.distinguish_nan_and_na` is on.

Setting `conv_null` to `False` with a `dtype_backend` of `"numpy_nullable"` or `"pyarrow"` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). When `dtype_backend` is `None` and `conv_null` is `False`:

- Primitive numeric and `char` columns keep [Deephaven nulls](../query-language/types/nulls.md) as ordinary numbers, such as `-2147483648` for an `int` column.
- Starting in version 44.0, a null in a Boolean or string column raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
</ParamTable>

## Returns

A [`pandas.DataFrame`](https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.html).

## Column data types and nulls

The data types of the DataFrame's columns, and the markers for missing values, depend on `dtype_backend`. For `dtype_backend=None`, see also the [`conv_null`](#parameters) parameter.

With `"numpy_nullable"` or `"pyarrow"`, `to_pandas` converts the table through [PyArrow](../../how-to-guides/pyarrow.md):

- Columns that get one of the data types listed under `dtype_backend` show each [Deephaven null](../query-language/types/nulls.md) as `pd.NA`.
- With `"numpy_nullable"` and pandas 3.0.0 or later, a [`NaN`](../query-language/types/NaNs.md) value in a `float` or `double` column also becomes `pd.NA`, so it cannot be told apart from a null, unless the pandas option `future.distinguish_nan_and_na` is on. Earlier versions of pandas keep it as `NaN`. To keep `NaN` and null apart, use `"pyarrow"`.
- Other columns use PyArrow's own conversion and its missing-value marker. For example, with `"numpy_nullable"`, an `Instant` column becomes `datetime64[ns, UTC]` and its nulls become `NaT`.
- A `ZonedDateTime` column becomes a UTC timestamp column. Its original time zone is not kept.

These timestamp types can differ for a table with a [Barrage schema](../../how-to-guides/data-import-export/barrage-schema.md), such as one created by [`deephaven.arrow.to_table`](../arrow/to-table.md). When `cols` is `None` or empty, the schema sets which columns are converted, their order, and their Arrow types. For example, a timestamp column imported from PyArrow with the time zone `Europe/Paris` keeps that time zone. Operations that change the columns, such as [`update`](../table-operations/select/update.md), remove the schema.

With `dtype_backend=None`, an `Instant` column becomes a `datetime64[ns]` column with no time zone, and its nulls become `NaT`. A `ZonedDateTime` column becomes an `object` column that holds Java `ZonedDateTime` objects.

Starting in version 43.0, Deephaven can [dictionary-encode](../../how-to-guides/pyarrow.md#convert-between-deephaven-and-pyarrow-tables) a column when it converts the table to Arrow. A dictionary-encoded column stores each distinct value once. This changes the column's data type in the DataFrame.

By default, Deephaven can dictionary-encode:

- String, Boolean, and other object columns that have few distinct values compared with their number of rows.
- String columns read from a file that stores them dictionary-encoded, such as Parquet.

Deephaven decides for each column when it converts the table. A column in a small table, or a column with only one distinct value, usually stays a plain column. Check the DataFrame's `dtypes` to see which columns became `category` columns.

It does not dictionary-encode array, vector, or map columns on its own. If the table has a [Barrage schema](../../how-to-guides/data-import-export/barrage-schema.md) and `cols` is `None` or empty, the encodings in that schema apply instead.

With `"numpy_nullable"` or `"pyarrow"`:

- A dictionary-encoded column becomes a pandas `category` column. Its nulls appear as `NaN`.
- A dictionary-encoded `Instant` or `ZonedDateTime` column is the exception. It keeps its timestamp data type, unless a Barrage schema gives it a timestamp type with no time zone.

To get a plain string or Boolean column, convert the `category` column with `astype`, or use `dtype_backend=None`.

## Examples

The following example uses [`new_table`](../table-operations/create/newTable.md) to create a table, then converts it to a [`pandas.DataFrame`](https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.html) with `to_pandas`.

```python order=result,source
from deephaven.pandas import to_pandas
from deephaven import new_table
from deephaven.column import int_col

source = new_table([int_col("Num1", [1, 2, 3, 4]), int_col("Num2", [5, 6, 7, 8])])

result = to_pandas(source)
```

The following example creates a table whose `Num` column holds one null value. It converts the table twice, first with the defaults and then with `dtype_backend=None` and `conv_null=False`, and prints each DataFrame and its data types. The second form suits code that expects plain NumPy data types and treats [Deephaven nulls](../query-language/types/nulls.md) as ordinary numbers.

```python order=:log
from deephaven.pandas import to_pandas
from deephaven import new_table
from deephaven.column import int_col
from deephaven.constants import NULL_INT

source = new_table([int_col("Num", [1, NULL_INT, 3])])

df_default = to_pandas(source)
print(df_default, df_default.dtypes, sep="\n")
df_no_null_conv = to_pandas(source, dtype_backend=None, conv_null=False)
print(df_no_null_conv, df_no_null_conv.dtypes, sep="\n")
```

With the default `dtype_backend`, the null is `<NA>` in an `Int32` column. With `dtype_backend=None` and `conv_null=False`, the null is `-2147483648` in an `int32` column. That number is the value of [`NULL_INT`](../query-language/types/nulls.md).

The following example uses [`empty_table`](../table-operations/create/emptyTable.md) and [`update`](../table-operations/select/update.md) to create a 1,000-row table whose `Side` column holds only two distinct strings. Deephaven dictionary-encodes the column, so it becomes a `category` column, and `astype` turns it back into a string column.

```python order=:log
from deephaven import empty_table
from deephaven.pandas import to_pandas

source = empty_table(1000).update("Side = i % 2 == 0 ? `Buy` : `Sell`")

df = to_pandas(source)
print(df.dtypes)
print(df["Side"].astype("string").dtype)
```

## Related documentation

- [Deephaven's table types](../../conceptual/table-types.md)
- [Barrage schema annotation](../../how-to-guides/data-import-export/barrage-schema.md)
- [Convert between Deephaven tables and pandas DataFrames](../../how-to-guides/use-pandas.md)
- [Create static tables](../../how-to-guides/new-and-empty-table.md#new_table)
- [Deephaven and PyArrow](../../how-to-guides/pyarrow.md)
- [Date-time](../query-language/types/date-time.md)
- [`empty_table`](../table-operations/create/emptyTable.md)
- [`int_col`](../table-operations/create/intCol.md)
- [`new_table`](../table-operations/create/newTable.md)
- [Nulls](../query-language/types/nulls.md)
- [`snapshot`](../table-operations/snapshot/snapshot.md)
- [`to_table`](./to-table.md)
- [`deephaven.arrow.to_table`](../arrow/to-table.md)
- [`update`](../table-operations/select/update.md)
- [`to_pandas` Pydoc](/core/pydoc/code/deephaven.pandas.html#deephaven.pandas.to_pandas)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
