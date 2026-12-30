---
title: to_table
---

The `to_table` method creates a new table from a `pandas.DataFrame`. `to_table` copies the DataFrame's data into the new table, so assigning new values in the DataFrame later does not affect the table. The exception is a column of Python objects that Deephaven stores as `org.jpy.PyObject`. That column holds references to the same objects, so changing one of those objects in place also changes the value in the table. For type and null mappings in both directions, see [Convert between Deephaven tables and pandas DataFrames](../../how-to-guides/use-pandas.md).

A missing value in a pandas nullable column, one where `isna` is `True`, becomes a Deephaven [null](../query-language/types/nulls.md). In a `Float32` or `Float64` column, that includes `None`, and `np.nan` unless pandas' `future.distinguish_nan_and_na` option is on. Any other `NaN` stays [`NaN`](../query-language/types/NaNs.md).

## Syntax

```python syntax
to_table(
    df: pandas.DataFrame,
    cols: list[str] | None = None,
    infer_objects: bool = True
) -> Table
```

## Parameters

<ParamTable>
<Param name="df" type="pandas.DataFrame">

The DataFrame to convert.

</Param>
<Param name="cols" type="list[str] | None" optional>

The columns to convert. If `cols` is not specified or is empty, `to_table` converts all columns. If any name in `cols` is not a column in `df`, `to_table` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
<Param name="infer_objects" type="bool" optional>

Whether to convert each DataFrame column whose pandas dtype is `object` to a more specific type before creating the table. pandas gives a column the `object` dtype when it holds mixed or generic Python values. When `True`, `to_table` calls the pandas [`convert_dtypes`](https://pandas.pydata.org/docs/reference/api/pandas.Series.convert_dtypes.html) method on each such column, which makes a pandas copy of that column. The default value is `True`.

</Param>
</ParamTable>

## Returns

A Deephaven table. Its column names can differ from the DataFrame's, as described in [Column names](#column-names).

## Column names

`to_table` renames any DataFrame column whose name is not a valid Deephaven column name. How it renames a column depends on which of two paths it uses to create the table:

- With pandas 2.0.0 or later, when any column being converted has a [`pandas.ArrowDtype`](https://pandas.pydata.org/docs/reference/api/pandas.ArrowDtype.html), `to_table` creates the table through [PyArrow](../../how-to-guides/pyarrow.md). On this path:
  - Every character other than an ASCII letter, digit, underscore, or dollar sign is removed.
  - The prefix `column_` is added when the original name is a [reserved word](../../how-to-guides/formulas.md#the-left-hand-side-lhs) or the remaining name starts with a digit.

  For example, `Shades.1` becomes `Shades1`, and `123` becomes `column_123`.

- In every other case, `to_table` uses the non-PyArrow path. That includes a DataFrame whose only PyArrow-backed columns are `pandas.StringDtype("pyarrow")` columns, and a DataFrame whose [PyArrow](../../how-to-guides/pyarrow.md) conversion fails. On this path:
  - Each run of characters other than letters, digits, and underscores becomes one underscore.
  - Such characters at the start or end of a name are removed.
  - Non-ASCII letters and digits are kept, and `$` is replaced like any other symbol.

  For example, `Shades.1` becomes `Shades_1`, `a$b` becomes `a_b`, and `café` stays `café`.

The non-PyArrow path adds no prefix, so a DataFrame with a column named `123` or `in` makes `to_table` raise a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). The PyArrow path renames such a column instead, for example to `column_123`.

On the non-PyArrow path, a name can keep non-ASCII letters, such as `café`. Such a name is valid in the table, but it does not follow the [rules for column names in formulas](../../how-to-guides/formulas.md#the-left-hand-side-lhs), so [rename](../table-operations/select/rename-columns.md) such columns before using them in a formula.

> [!WARNING]
> If two column names become the same under the non-PyArrow rules, `to_table` keeps only the last of those columns and does not raise an error. For example, a DataFrame with columns named `a.b` and `a b` gives a table with one `a_b` column. Give such columns distinct names in the DataFrame first.

## Index

`to_table` does not convert the DataFrame's index, except on the PyArrow path described in [Column names](#column-names). On that path:

- The default index, a `RangeIndex`, adds no columns.
- Any other index adds one column per index level, after the data columns.
- Each index column takes its level's name, renamed with the PyArrow rules if needed.
- A level with no name, or whose name matches one of the columns being converted, is named `__index_level_N__`, where `N` is the level's position in the index, starting at 0.
- The PyArrow conversion fails if it cannot read the index's type into a table — for example, the PyArrow type `large_string`, which an index of Python strings uses by default in pandas 3.0.0 or later. `to_table` then uses the non-PyArrow path, so the table has no index columns and the non-PyArrow renaming rules apply.

To keep the index out of the table, call `df.reset_index(drop=True)` before `to_table`.

## Examples

The following example uses pandas to create a DataFrame, then converts it to a Deephaven table with `to_table`.

```python order=result,df
from deephaven.pandas import to_table
import pandas as pd

d = {"Column1": [1, 2], "Column2": [3, 4]}
df = pd.DataFrame(data=d)

result = to_table(df)
```

The following example uses the `cols` parameter to convert only the specified columns.

```python order=result,df
from deephaven.pandas import to_table
import pandas as pd

d = {"Column1": [1, 2], "Column2": [3, 4]}
df = pd.DataFrame(data=d)

result = to_table(df, cols=["Column1"])
```

The following example creates a DataFrame with a column of pandas dtype `object`. Columns `A` and `B` have numeric dtypes. Column `C` has the `object` dtype because it holds `pandas.NA`, so inference affects only `C`. The example converts the DataFrame twice: once with the default `infer_objects=True` and once with `infer_objects=False`. The [`meta_table`](../table-operations/metadata/meta_table.md) of each resulting table shows the difference in column types.

```python order=infer_meta,no_infer_meta,result_infer,result_no_infer,df
from deephaven.pandas import to_table
import pandas as pd

df = pd.DataFrame({"A": [1, 2, 3], "B": [1, 2.1, 3], "C": [1, pd.NA, 3]})

result_infer = to_table(df)
result_no_infer = to_table(df, infer_objects=False)

infer_meta = result_infer.meta_table
no_infer_meta = result_no_infer.meta_table
```

In `infer_meta`, column `C` is a `long` column, and its missing value becomes a Deephaven [null](../query-language/types/nulls.md). In `no_infer_meta`, column `C` is a [`PyObject`](../python/deephaven-python-types.md) column, which holds generic Python objects, and its missing value stays a `pandas.NA` object rather than a Deephaven null.

The following example converts a DataFrame whose column names contain characters other than letters, digits, and underscores. The example prints the original column names. The DataFrame has no `pandas.ArrowDtype` columns, so `to_table` renames its columns with the non-PyArrow rules described in [Column names](#column-names). In `result`, the columns are named `Shades_1` and `Price`.

```python order=:log,result
from deephaven.pandas import to_table
import pandas as pd

df = pd.DataFrame({"Shades.1": [1, 2], "Price ($)": [3.5, 4.0]})
print(list(df.columns))

result = to_table(df)
```

The following example converts a DataFrame whose columns have a `pandas.ArrowDtype` and whose index is an integer index named `Label`, so `to_table` uses the PyArrow path. In `result`, the index becomes a third column named `Label`, after the `X` and `Y` columns.

```python order=result
from deephaven.pandas import to_table
import pandas as pd
import pyarrow as pa

df = pd.DataFrame(
    {"X": [1, 2], "Y": [3, 4]},
    index=pd.Index([10, 20], name="Label"),
).astype(pd.ArrowDtype(pa.int64()))

result = to_table(df)
```

## Related documentation

- [Create a new table](../../how-to-guides/new-and-empty-table.md#new_table)
- [Convert between Deephaven tables and pandas DataFrames](../../how-to-guides/use-pandas.md)
- [Deephaven and PyArrow](../../how-to-guides/pyarrow.md)
- [Formulas](../../how-to-guides/formulas.md)
- [`meta_table`](../table-operations/metadata/meta_table.md)
- [`new_table`](../table-operations/create/newTable.md)
- [`rename_columns`](../table-operations/select/rename-columns.md)
- [`to_pandas`](./to-pandas.md)
- [Deephaven Python types](../python/deephaven-python-types.md)
- [Null values](../query-language/types/nulls.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`to_table` Pydoc](/core/pydoc/code/deephaven.pandas.html#deephaven.pandas.to_table)
