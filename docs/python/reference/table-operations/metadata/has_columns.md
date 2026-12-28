---
title: has_columns
---

The `has_columns` method checks whether a table contains all of the given column names.

## Syntax

```python syntax
source.has_columns(cols: str | Sequence[str]) -> bool
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str]">

The column name(s).

</Param>
</ParamTable>

## Returns

A boolean value that is `True` if the table contains all of the provided column names, or `False` if the table lacks _any_ of them.

## Example

The following example checks for the existence of certain column names in a table with three columns. It checks a single column name and lists of column names. The second and fourth calls return `False` because `NotAColumnName` and `NotAName` are not columns in the table.

```python order=:log
from deephaven import new_table
from deephaven.column import string_col

source = new_table(
    [
        string_col("Title", ["content"]),
        string_col("ColumnName", ["column_content"]),
        string_col("AnotherColumn", ["string"]),
    ]
)

print(source.has_columns("Title"))
print(source.has_columns("NotAColumnName"))
print(source.has_columns(["Title", "ColumnName"]))
print(source.has_columns(["Title", "NotAName"]))
```

## Related documentation

- [Access table metadata](../../../how-to-guides/metadata.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [`new_table`](../create/newTable.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.has_columns)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#hasColumns(java.lang.String...))
