---
title: rename_columns
---

The `rename_columns` method creates a new table with the specified columns renamed. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```python syntax
rename_columns(cols: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

Columns to rename in the new table. Each rename uses the syntax `"X = Y"`, which renames source column `Y` to `X`.

- All renames apply simultaneously, so `["A = B", "B = A"]` swaps two columns.
- The result keeps the original column order. Each renamed column stays in the position of its source column.
- `rename_columns` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if a source column does not exist, or if a source or destination column appears more than once.

</Param>
</ParamTable>

> [!IMPORTANT]
> If a new column name matches an existing column that the same call does not also rename, `rename_columns` silently replaces the existing column.

## Returns

A new table with the specified columns renamed.

## Examples

The following example renames columns `A` and `C`:

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["apple", "apple", "orange", "orange", "plum", "plum"]),
        int_col("B", [1, 1, 2, 2, 3, 3]),
        string_col(
            "C", ["Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"]
        ),
        int_col("D", [1, 2, 12, 3, 2, 3]),
    ]
)

result = source.rename_columns(cols=["Fruit = A", "Type = C"])
```

The following example swaps the names of columns `B` and `D`. Because the renames are simultaneous, neither column replaces the other. The data in each column stays in place and only the names change, so the result has columns `A`, `D`, `C`, and `B`:

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["apple", "apple", "orange", "orange", "plum", "plum"]),
        int_col("B", [1, 1, 2, 2, 3, 3]),
        string_col(
            "C", ["Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"]
        ),
        int_col("D", [1, 2, 12, 3, 2, 3]),
    ]
)

result = source.rename_columns(cols=["B = D", "D = B"])
```

The following example renames column `C` to `A`. Because `A` already exists and the call does not rename it, the renamed `C` column silently replaces it. The renamed column keeps the position of `C`, so the result has columns `B`, `A`, and `D`:

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["apple", "apple", "orange", "orange", "plum", "plum"]),
        int_col("B", [1, 1, 2, 2, 3, 3]),
        string_col(
            "C", ["Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"]
        ),
        int_col("D", [1, 2, 12, 3, 2, 3]),
    ]
)

result = source.rename_columns(cols=["A = C"])
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#renameColumns(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.rename_columns)
