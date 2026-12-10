---
title: abs_sum_by
---

`abs_sum_by` groups a table by its key columns (sometimes called grouping columns or group-by columns), which are the columns named in `by`, and returns the absolute sum of each non-key column for each group. The absolute sum is the sum of the absolute values in a column, not the absolute value of the column's sum. It ignores null values. If every value in a group is null, the absolute sum for that group is null. For a Boolean column, the absolute sum is the number of `true` values in each group.

> [!CAUTION]
> `abs_sum_by` supports numeric columns (`byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, and `BigDecimal`), `char` columns, and Boolean columns. A non-key column of any other type, such as a string column, raises an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```python syntax
table.abs_sum_by(by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns the absolute sum of every column over the whole table.
- `"X"` or `["X"]` returns the absolute sum of each non-key column for each unique value in column `X`.
- `["X", "Y"]` returns the absolute sum of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table containing the absolute sum for each group. Integer, `char`, and Boolean columns produce `long` results. `float`, `double`, `BigInteger`, and `BigDecimal` columns keep their type. With no key columns, the result has a single row, or no rows if the source table is empty.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## Examples

In this example, `abs_sum_by` returns the absolute sum of each column over the whole table.

```python order=source,result
from deephaven import new_table
from deephaven.column import int_col

source = new_table(
    [
        int_col("Number1", [100, -44, 49, 11, -66, 50, 29, 18, -70]),
        int_col("Number2", [-55, 76, 20, 130, 230, -50, 73, 137, 214]),
    ]
)

result = source.abs_sum_by()
```

The absolute sum of `Number1` is 437, while its plain sum is 77, because each negative value adds its magnitude instead of subtracting it.

In this example, `abs_sum_by` returns the absolute sum as grouped by `X`. Because the absolute sum cannot be computed for the string column `Y`, the example removes it with [`drop_columns`](../select/drop-columns.md) before calling `abs_sum_by`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number1", [100, -44, 49, 11, -66, 50, 29, 18, -70]),
        int_col("Number2", [-55, 76, 20, 130, 230, -50, 73, 137, 214]),
    ]
)

result = source.drop_columns(cols=["Y"]).abs_sum_by(by=["X"])
```

In this example, `abs_sum_by` returns the absolute sum as grouped by both `X` and `Y`. Because `Y` is now a key column, it does not need to be dropped.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number1", [100, -44, 49, 11, -66, 50, 29, 18, -70]),
        int_col("Number2", [-55, 76, 20, 130, 230, -50, 73, 137, 214]),
    ]
)

result = source.abs_sum_by(by=["X", "Y"])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`agg_by`](./aggBy.md)
- [`agg.abs_sum`](./AggAbsSum.md)
- [`drop_columns`](../select/drop-columns.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.abs_sum_by)
