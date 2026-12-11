---
title: sum_by
---

`sum_by` groups a table by the key columns (sometimes called grouping columns or group-by columns), which are the columns named in `by`, and returns the total sum of each non-key column for each group.

`sum_by` ignores null values, and a group whose values are all null has a null sum. For a Boolean column, the sum is the number of `true` values in each group.

> [!CAUTION]
> `sum_by` supports numeric columns (`byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, and `BigDecimal`), `char` columns, and Boolean columns. A non-key column of any other type, such as a string column, results in an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```python syntax
table.sum_by(by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns a single row with the total sum of every column in the table, or no rows if the source table is empty.
- `"X"` or `["X"]` returns the total sum of each non-key column for each unique value in column `X`.
- `["X", "Y"]` returns the total sum of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns and the sum of each non-key column. Sums of `byte`, `short`, `int`, `long`, `char`, and Boolean columns are `long`. Sums of `float`, `double`, `BigInteger`, and `BigDecimal` columns keep the input type. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `sum_by`

`sum_by` computes the sum of every non-key column. To sum only some columns, use one of these:

- Remove the other columns with [`drop_columns`](../select/drop-columns.md) before calling `sum_by`, as the first two examples below do.
- Use [`agg_by`](./aggBy.md) with [`agg.sum_`](./AggSum.md).

Use [`agg_by`](./aggBy.md) to combine the sum with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation.

## Examples

In this example, `sum_by` returns the sum of `Number` across the whole table. Because `sum_by` cannot sum the string columns `X` and `Y`, the example removes them with [`drop_columns`](../select/drop-columns.md) before calling `sum_by`.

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

result = source.drop_columns(cols=["X", "Y"]).sum_by()
```

In this example, `sum_by` returns the sum of `Number` for each unique value in `X`. Because `sum_by` cannot sum the string column `Y`, the example removes it with [`drop_columns`](../select/drop-columns.md) before calling `sum_by`.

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

result = source.drop_columns(cols=["Y"]).sum_by(by=["X"])
```

In this example, `sum_by` returns the sum of `Number` for each unique combination of values in `X` and `Y`. This example drops no columns, because `X` and `Y` are both key columns and `Number` is the only column left to sum.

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

result = source.sum_by(by=["X", "Y"])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg_by`](./aggBy.md)
- [`agg.sum_`](./AggSum.md)
- [`drop_columns`](../select/drop-columns.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.sum_by)
