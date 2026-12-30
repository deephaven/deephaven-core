---
title: median_by
---

`median_by` groups a table by the key columns — the columns named in `by`, sometimes called grouping columns or group-by columns — and returns the median of each non-key column for each group. It ignores null values. In a `float` or `double` column, a group that contains a `NaN` value produces `NaN` by default. When the [`AggregationProcessor.percentileIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property is `true`, `median_by` ignores `NaN` values as well.

## Syntax

```python syntax
table.median_by(by: str | Sequence[str] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="by" type="str | Sequence[str] | None" optional>

The column(s) by which to group data.

- `None` (default) or `[]` returns the median value of every column in the table.
- `"X"` or `["X"]` returns the median of each non-key column for each unique value in column `X`.
- `["X", "Y"]` returns the median of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group. It holds the key columns and the median of each non-key column. With no key columns, the result has a single row, or no rows if the source table is empty.

When a group has an even number of values, the median depends on the column type:

- For `int`, `long`, `float`, and `double` columns, the median is the average of the two middle values.
- For all other types, including `byte`, `short`, `char`, and `String`, the median is the higher of the two middle values.

The result column type depends on the input column type:

- `int`, `long`, and `double` columns produce `double` results.
- `float` columns produce `float` results.
- Columns of every other type keep their type.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `median_by`

Use `median_by` to compute the median of every non-key column in one call. Use [`agg.median`](./AggMed.md) in [`agg_by`](./aggBy.md) instead to:

- Aggregate only some columns.
- Rename the result columns.
- Combine the median with [other aggregations](../../../how-to-guides/combined-aggregations.md).
- Use the higher of the two middle values instead of their average for `int`, `long`, `float`, and `double` columns. Pass `average_evenly_divided=False`, and the result column keeps the input column's type.

## Examples

In this example, `median_by` returns the median value for each column.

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

result = source.median_by()
```

The result has one row. Each column holds its middle value in sort order: `X` is `B`, `Y` is `N`, and `Number` is 76.0, as a `double`.

In this example, `median_by` returns the median of each non-key column for each unique value in `X`.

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

result = source.median_by(by=["X"])
```

The `B` group has four values. Its `Number` median is the average of the two middle values, 76 and 137, which is 106.5. Its `Y` median is the higher of the two middle values, `O` and `P`, which is `P`.

In this example, `median_by` returns the median of each non-key column for each unique combination of values in `X` and `Y`.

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

result = source.median_by(by=["X", "Y"])
```

The `A`/`M` group contains two values, 55 and 50, so its median is their average, 52.5.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`agg_by`](./aggBy.md)
- [`agg.median`](./AggMed.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.median_by)
