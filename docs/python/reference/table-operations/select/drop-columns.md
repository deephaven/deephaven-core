---
title: drop_columns
---

The `drop_columns` method creates a table with the same number of rows as the source table but omits the columns named in `cols`. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```python syntax
drop_columns(cols: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The columns to omit from the new table. Every named column must exist in the source table; otherwise, `drop_columns` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). If no columns are named, the method returns the source table unchanged.

</Param>
</ParamTable>

## Returns

A new table that includes the same number of rows as the source table, with the specified columns omitted.

## Examples

The following example drops columns `B` and `D` from `source`, so `result` contains only columns `A` and `C`.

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

result = source.drop_columns(cols=["B", "D"])
```

## Related documentation

- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md#drop-columns-from-a-table)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Choose the right column selection method](../../../how-to-guides/use-select-view-update.md#choose-the-right-column-selection-method)
- [`lazy_update`](./lazy-update.md)
- [`select`](./select.md)
- [`view`](./view.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/TableOperations.html#dropColumns(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.drop_columns)
