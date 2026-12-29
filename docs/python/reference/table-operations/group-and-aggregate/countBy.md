---
title: count_by
---

`count_by` groups the table by its key columns. The key columns are the columns named in `by`, and they are sometimes called grouping columns or group-by columns. It returns the number of rows in each group in an output column named by `col`. With no key columns, it counts every row in the table.

## Syntax

```
table.count_by(col: str, by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="col" type="str">

The name of the output column containing the count.

</Param>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` outputs the total count of rows in the table.
- `"X"` or `["X"]` outputs the count of each group in column `X`.
- `["X", "Y"]` outputs the count of each unique combination of values in the `X` and `Y` columns.

</Param>
</ParamTable>

## Returns

A new table with one row for each group. It contains the key columns and a `long` count column. When no key columns are given, the table has a single row that contains only the count column, or no rows if the source table is empty. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), each count covers every row received since the operation started.

## When to use `count_by`

Use `count_by` when a row count is the only [aggregation](../../../conceptual/aggregations.md) you need. To compute a count alongside other aggregations in one operation, pass [`agg.count_`](./AggCount.md) to [`agg_by`](./aggBy.md).

## Examples

The following example counts all rows in the table and stores the result in a new column, `Count`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.count_by("Count")
```

The following example counts the rows in each group of `X` and stores the result in a new column, `Count`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.count_by("Count", by=["X"])
```

The following example counts the rows in each unique combination of `X` and `Y` and stores the result in a new column, `Count`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.count_by("Count", by=["X", "Y"])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg_by`](./aggBy.md)
- [`agg.count_`](./AggCount.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.count_by)
