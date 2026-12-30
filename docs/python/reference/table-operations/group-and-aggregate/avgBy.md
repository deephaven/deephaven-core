---
title: avg_by
---

`avg_by` groups a table by its key columns — the columns named in `by`, sometimes called grouping columns or group-by columns — and returns the average (mean) of each non-key column for each group. It ignores null values.

> [!CAUTION]
> `avg_by` supports numeric columns (`byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, and `BigDecimal`) and `char` columns. A non-key column of any other type, such as a string column, raises an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```python syntax
table.avg_by(by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns the average of every column in the table.
- `"X"` or `["X"]` returns the average of each non-key column for each unique value in column `X`.
- `["X", "Y"]` returns the average of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns followed by the average of each non-key column. The average is a `double` for numeric primitive and `char` columns, and a `BigDecimal` for `BigInteger` and `BigDecimal` columns. A `BigDecimal` average is rounded half up to the number of decimal places in the group's sum, so the average of the `BigInteger` values 1 and 2 is 2. If every value in a group is null, the average for that group is null. With no key columns, the table has a single row, or no rows if the source table is empty.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `avg_by`

`avg_by` computes the average of every non-key column. To average only some columns, either remove the other columns with [`drop_columns`](../select/drop-columns.md) before calling `avg_by`, as the first two examples below do, or use [`agg_by`](./aggBy.md) with [`agg.avg`](./AggAvg.md). Use `agg_by` to combine the average with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation.

## Examples

In this example, `avg_by` has no key columns, so it returns one row that holds the average of `Number`. Because `avg_by` cannot average the string columns `X` and `Y`, [`drop_columns`](../select/drop-columns.md) removes these columns first.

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

result = source.drop_columns(cols=["X", "Y"]).avg_by()
```

In this example, `avg_by` groups by `X` and returns the average of `Number` for each unique value of `X`. Because `avg_by` cannot average the string column `Y`, [`drop_columns`](../select/drop-columns.md) removes this column first.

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

result = source.drop_columns(cols=["Y"]).avg_by(by=["X"])
```

In this example, `avg_by` groups by `X` and `Y` and returns the average of `Number` for each unique combination of `X` and `Y`. Because both string columns are key columns, this example does not need [`drop_columns`](../select/drop-columns.md).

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

result = source.avg_by(by=["X", "Y"])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg.avg`](./AggAvg.md)
- [`agg_by`](./aggBy.md)
- [`drop_columns`](../select/drop-columns.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.avg_by)
