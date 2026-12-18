---
title: wavgBy
---

`wavgBy` groups a table by the key columns (sometimes called grouping columns or group-by columns), which are the columns named in `groupByColumns`, and returns one row per group. Each row holds the weighted average of every column except the key columns and the weight column named in `weightColumn`. The weighted average of a column is the sum of each value multiplied by its weight, divided by the sum of the weights.

- Each weighted-average column in the result is a `double`.
- For each column, `wavgBy` skips rows where that column's value or the weight is null. If every row in a group has a null value or weight for a column, that column's weighted average for the group is null.
- If a value or its weight in a group is NaN or infinite, that column's weighted average for the group is NaN, even when the other one in that row is null.

> [!CAUTION]
> The weight column and every column being averaged must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type, such as a string, `BigInteger`, or `BigDecimal` column, throws an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```groovy syntax
table.wavgBy(String weightColumn)
table.wavgBy(String weightColumn, String... groupByColumns)
table.wavgBy(String weightColumn, ColumnName... groupByColumns)
table.wavgBy(String weightColumn, Collection<String> groupByColumns)
```

## Parameters

Call `wavgBy` with only `weightColumn` to return the weighted average of every column except the weight column as a single row, or no rows if the source table is empty.

<ParamTable>
<Param name="weightColumn" type="String">

The name of the weight column.

</Param>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` returns the weighted average of each non-key column except the weight column for each unique value in column `X`.
- `"X", "Y"` returns the weighted average of each non-key column except the weight column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects.

- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the weighted average of each non-key column except the weight column for each unique value in column `X`.
- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)), [`ColumnName.of("Y")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the weighted average of each non-key column except the weight column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data.

- `["X"]` returns the weighted average of each non-key column except the weight column for each unique value in column `X`.
- `["X", "Y"]` returns the weighted average of each non-key column except the weight column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns and the weighted average of every column except the key columns and the weight column. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `wavgBy`

Use `wavgBy` when you need the weighted average of every column except the key columns and the weight column. To average only some columns, rename the outputs, or combine a weighted average with [other aggregations](../../../how-to-guides/combined-aggregations.md), use [`AggWAvg`](./AggWAvg.md) with [`aggBy`](./aggBy.md).

## Examples

In this example, `wavgBy` returns the weighted average of the `Num1` column, weighted by the `Num2` column, with no key columns.

```groovy order=source,result
source = newTable(
    intCol("Num1", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
    intCol("Num2", 5, 4, 3, 2, 1, 1, 1, 1, 1, 1)
)

result = source.wavgBy("Num2")
```

The result has one row. `Num1` is 3.75: the weighted sum 75 divided by the sum of the weights, 20.

In this example, `wavgBy` returns the weighted average of the `Num1` column, weighted by the `Num2` column and grouped by the `Letter` column.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "B", "A", "B", "A", "B", "A", "B", "A", "B"),
    intCol("Num1", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
    intCol("Num2", 5, 4, 3, 2, 1, 1, 1, 1, 1, 1)
)

result = source.wavgBy("Num2", "Letter")
```

The result has one row per value of `Letter`. `Num1` is about 3.18 for `A` (35 divided by 11) and about 4.44 for `B` (40 divided by 9).

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`aggBy`](./aggBy.md)
- [`AggWAvg`](./AggWAvg.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`wsumBy`](./wsumBy.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`wavgBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#wavgBy(java.lang.String))
