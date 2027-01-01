---
title: maxBy
---

`maxBy` groups the table by the key columns — the columns named in `groupByColumns`, sometimes called grouping columns or group-by columns — and returns the maximum value of each non-key column for each group. With no key columns, it returns the maximum value of each column.

- **Column types:** every non-key column must be numeric or `Comparable`, such as a string or timestamp column. Strings compare in [sort](../sort/sort.md) order, where uppercase letters come before lowercase letters.
- **Null and NaN values:** `maxBy` ignores null values. In a `float` or `double` column, a group that contains a `NaN` value produces `NaN` by default. When the [`AggregationProcessor.minMaxIgnoreNaN`](../../../how-to-guides/configuration/configuration-properties.md#aggregations) configuration property is `true`, `maxBy` ignores `NaN` values as well.

## Syntax

```groovy syntax
table.maxBy()
table.maxBy(String... groupByColumns)
table.maxBy(ColumnName... groupByColumns)
table.maxBy(Collection<String> groupByColumns)
```

## Parameters

Calling `maxBy` with no arguments returns the maximum value of each column in the table.

<ParamTable>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` groups by column `X` and returns the maximum value of each non-key column for each group.
- `"X", "Y"` groups by each unique combination of values in columns `X` and `Y` and returns the maximum value of each non-key column for each group.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects, for example [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)).

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data, as a collection of column names, for example `["X", "Y"]`.

</Param>
</ParamTable>

## Returns

A new table containing one row per group, with the key columns and the maximum value of each non-key column. With no key columns, the table has a single row, or no rows if the source table is empty. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `maxBy`

`maxBy` computes the maximum of every non-key column. To compute the maximum of only some columns, or to combine it with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation, use [`aggBy`](./aggBy.md) with [`AggMax`](./AggMax.md).

## Examples

The following example calls `maxBy` with no key columns, so it returns the maximum value of each column.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.maxBy()
```

The result is a single row. `maxBy` computes each column's maximum independently, so the row holds `C`, `P`, and `230` even though no row in `source` contains all three values.

The following example groups by `X` and returns the maximum value of `Y` and `Number` for each group.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.maxBy("X")
```

In the result, group `A` holds `O` and `55`, which come from different source rows.

The following example groups by `X` and `Y` and returns the maximum value of `Number` for each unique combination of `X` and `Y`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.maxBy("X", "Y")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [Configuration properties reference](../../../how-to-guides/configuration/configuration-properties.md)
- [`aggBy`](./aggBy.md)
- [`AggMax`](./AggMax.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`sort`](../sort/sort.md)
- [`stringCol`](../create/stringCol.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`maxBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#maxBy(java.lang.String...))
