---
title: medianBy
---

`medianBy` groups a table by the key columns — the columns named in `groupByColumns`, sometimes called grouping columns or group-by columns — and returns the median of each non-key column for each group. It ignores null values. In a `float` or `double` column, a group that contains a `NaN` value produces `NaN` by default. When the [`AggregationProcessor.percentileIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property is `true`, `medianBy` ignores `NaN` values as well.

## Syntax

```groovy syntax
table.medianBy()
table.medianBy(String... groupByColumns)
table.medianBy(ColumnName... groupByColumns)
table.medianBy(Collection<String> groupByColumns)
```

## Parameters

Calling `medianBy` with no arguments returns the median value of every column in the table.

<ParamTable>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` returns the median of each non-key column for each unique value in column `X`.
- `"X", "Y"` returns the median of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects, for example [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)).

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data, as a single collection of column names, such as `["X"]` or `["X", "Y"]`.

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

## When to use `medianBy`

Use `medianBy` to compute the median of every non-key column in one call. Use [`AggMed`](./AggMed.md) in [`aggBy`](./aggBy.md) instead to:

- Aggregate only some columns.
- Rename the result columns.
- Combine the median with [other aggregations](../../../how-to-guides/combined-aggregations.md).
- Use the higher of the two middle values instead of their average for `int`, `long`, `float`, and `double` columns. Pass `false` as the first argument, for example [`AggMed(false, "Number")`](./AggMed.md), and the result column keeps the input column's type.

## Examples

In this example, `medianBy` returns the median value for each column.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.medianBy()
```

The result has one row. Each column holds its middle value in sort order: `X` is `B`, `Y` is `N`, and `Number` is 76.0, as a `double`.

In this example, `medianBy` returns the median of each non-key column for each unique value in `X`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.medianBy("X")
```

The `B` group has four values. Its `Number` median is the average of the two middle values, 76 and 137, which is 106.5. Its `Y` median is the higher of the two middle values, `O` and `P`, which is `P`.

In this example, `medianBy` returns the median of each non-key column for each unique combination of values in `X` and `Y`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.medianBy("X", "Y")
```

The `A`/`M` group contains two values, 55 and 50, so its median is their average, 52.5.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`aggBy`](./aggBy.md)
- [`AggMed`](./AggMed.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`medianBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#medianBy(java.lang.String...))
