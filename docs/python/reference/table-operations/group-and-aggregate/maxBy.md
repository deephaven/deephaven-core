---
title: max_by
---

`max_by` groups the table by the key columns — the columns named in `by`, sometimes called grouping columns or group-by columns — and returns the maximum value of each non-key column for each group. With no key columns, it returns the maximum value of each column.

- **Column types:** every non-key column must be numeric or `Comparable`, such as a string or timestamp column. Strings compare in [sort](../sort/sort.md) order, where uppercase letters come before lowercase letters.
- **Null and NaN values:** `max_by` ignores null values. In a `float` or `double` column, a group that contains a `NaN` value produces `NaN` by default. When the [`AggregationProcessor.minMaxIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property is `true`, `max_by` ignores `NaN` values as well.

## Syntax

```python syntax
table.max_by(by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns the maximum value of each column in the table.
- `"X"` or `["X"]` groups by column `X` and returns the maximum value of each non-key column for each group.
- `["X", "Y"]` groups by each unique combination of values in columns `X` and `Y` and returns the maximum value of each non-key column for each group.

</Param>
</ParamTable>

## Returns

A new table containing one row per group, with the key columns and the maximum value of each non-key column. With no key columns, the table has a single row, or no rows if the source table is empty. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `max_by`

`max_by` computes the maximum of every non-key column. To compute the maximum of only some columns, or to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation, use [`agg_by`](./aggBy.md) with [`agg.max_`](./AggMax.md).

## Examples

The following example calls `max_by` with no key columns, so it returns the maximum value of each column.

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

result = source.max_by()
```

The result is a single row. `max_by` computes each column's maximum independently, so the row holds `C`, `P`, and `230` even though no row in `source` contains all three values.

The following example groups by `X` and returns the maximum value of `Y` and `Number` for each group.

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

result = source.max_by(by=["X"])
```

In the result, group `A` holds `O` and `55`, which come from different source rows.

The following example groups by `X` and `Y` and returns the maximum value of `Number` for each unique combination of `X` and `Y`.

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

result = source.max_by(by=["X", "Y"])
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`agg_by`](./aggBy.md)
- [`agg.max_`](./AggMax.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`sort`](../sort/sort.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.max_by)
