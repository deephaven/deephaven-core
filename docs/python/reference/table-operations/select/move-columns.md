---
title: move_columns
---

The `move_columns` method creates a new table with the specified columns moved to the given column index, optionally renaming them. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```python syntax
move_columns(idx: int, cols: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="idx" type="int">

The zero-based column index at which to place the specified columns in the new table, so index 2 is the third column. A negative index places the columns first, and an index past the last column places them last.

</Param>
<Param name="cols" type="str | Sequence[str]">

The column(s) to move. Each entry can be a column name or a rename expression of the form `"NewColumnName = OldColumnName"`.

Renames follow the same rules as [`rename_columns`](./rename-columns.md), except that renamed columns move to `idx` instead of staying in place. The method applies all renames simultaneously, so two columns can swap names. If a new name matches an existing column that `cols` does not also move (as a column name or as the source of a rename), the method drops that existing column from the result.

The method raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if a source column does not exist or if a source or destination column appears more than once.

</Param>
</ParamTable>

## Returns

A new table with the specified columns inserted at the given index, in the order they appear in `cols`. All other columns keep their original order, minus any column that a rename replaces.

## Examples

The following example moves column `C` to the second position (index 1) in the new table.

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

result = source.move_columns(idx=1, cols=["C"])
```

The following example moves columns `C` and `D` to the second and third positions (indexes 1 and 2) in the new table.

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

result = source.move_columns(idx=1, cols=["C", "D"])
```

The following example moves column `C` to the second position (index 1) and renames it to `Variety` in the same call.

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

result = source.move_columns(idx=1, cols=["Variety = C"])
```

The following example moves column `D` to the first position and renames it to `B`. Because the call does not also move the existing `B` column, the result drops it.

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

result = source.move_columns(idx=0, cols=["B = D"])
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md)
- [`move_columns_up`](./move-columns-up.md)
- [`move_columns_down`](./move-columns-down.md)
- [`rename_columns`](./rename-columns.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#moveColumns(int,java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.move_columns)
