---
title: move_columns_up
---

The `move_columns_up` method creates a new table with the specified columns moved to the leftmost positions, in the order given. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```python syntax
move_columns_up(cols: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

Columns to move to the left side of the new table. To rename a column as it moves, use the syntax `NewColumnName = OldColumnName`. A rename follows the same rules as [`rename_columns`](./rename-columns.md): if the new name matches an existing column that `cols` does not also move, the result omits that existing column. The method applies all renames simultaneously, so two columns can swap names.

Each source column must exist, and no source or destination column can appear more than once. Otherwise, the method raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
</ParamTable>

## Returns

A new table with the specified columns first, in the order given, followed by the remaining columns in their original order, minus any column that a rename replaces.

## Examples

The following example creates a table and then:

- Moves column `B` to the first position.
- Moves columns `D` and `B` to the first two positions, in that order.
- Moves column `C` to the first position and renames it to `Variety`.
- Moves column `C` to the first position and renames it to `A`, which replaces the existing column `A`.

```python order=source,result_one,result_two,result_renamed,result_replaced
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

result_one = source.move_columns_up(cols=["B"])
result_two = source.move_columns_up(cols=["D", "B"])
result_renamed = source.move_columns_up(cols=["Variety = C"])
result_replaced = source.move_columns_up(cols=["A = C"])
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md)
- [`move_columns`](./move-columns.md)
- [`move_columns_down`](./move-columns-down.md)
- [`rename_columns`](./rename-columns.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#moveColumnsUp(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.move_columns_up)
