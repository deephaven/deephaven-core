---
title: to_string
---

The `to_string` method returns the first `num_rows` rows of a table as a pipe-delimited string.

## Syntax

```python syntax
source.to_string(num_rows: int = 10, cols: str | Sequence[str] | None = None) -> str
```

## Parameters

<ParamTable>
<Param name="num_rows" type="int" optional>

The number of rows from the beginning of the table to return. Default is 10.

</Param>
<Param name="cols" type="str | Sequence[str] | None" optional>

The column name(s) to include in the string, in the order given. Default is `None`, which includes all columns in the table's column order.

</Param>
</ParamTable>

## Returns

A pipe-delimited string containing the first `num_rows` rows of the table, with values padded to fixed-width columns. The first line lists the column names, and the second line is a separator of dashes, with `+` where the column boundaries fall.

Values wider than their column are handled as follows:

- Text and other non-numeric values are truncated and end in `...`.
- Array values are truncated and end in `...]`.
- A `double` value in scientific notation loses trailing digits of its mantissa, without a marker.
- Other numeric values are printed in full.

`Instant` values are formatted in the server JVM's default time zone.

## Example

The following example prints a table with the default arguments, and then with `num_rows` and `cols` set.

```python order=:log
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col(
            "Letter", ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L"]
        ),
        int_col("Number", [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]),
    ]
)

# First 10 rows, all columns
print(source.to_string())

# First 4 rows, only the Letter column
print(source.to_string(num_rows=4, cols="Letter"))
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Access table metadata](../../../how-to-guides/metadata.md#to_string)
- [`new_table`](../create/newTable.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.to_string)
