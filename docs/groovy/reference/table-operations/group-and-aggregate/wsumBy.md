---
title: wsumBy
---

`wsumBy` groups a table by the key columns — the columns named in `groupByColumns`, sometimes called grouping columns or group-by columns — and returns one row per group. Each row holds the weighted sum of every column except the key columns and the weight column named in `weightColumn`. The weighted sum of a column is the sum of each value multiplied by its weight.

- For each column, `wsumBy` skips rows where that column's value or the weight is null. If every row in a group has a null value or weight for a column, that column's result for the group is null.
- There is an exception to skipping nulls: when the weight column and a summed column are both integral, a null in a `byte`, `short`, `int`, or `char` column is not skipped and produces a wrong sum. To skip those nulls, convert the columns to `long` or `double` first with [`update`](../select/update.md), for example `update("W = (long) W", "V = (long) V")`.
- If a value or its weight in a group is NaN or infinite, that column's result for the group is NaN, even when the other one in that row is null.

> [!CAUTION]
> The weight column and every column being summed must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type, such as a string, `BigInteger`, or `BigDecimal` column, throws an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```groovy syntax
table.wsumBy(String weightColumn)
table.wsumBy(String weightColumn, String... groupByColumns)
table.wsumBy(String weightColumn, ColumnName... groupByColumns)
table.wsumBy(String weightColumn, Collection<String> groupByColumns)
```

## Parameters

Call `wsumBy` with only `weightColumn` to return the weighted sum of every column except the weight column as a single row, or no rows if the source table is empty.

<ParamTable>
<Param name="weightColumn" type="String">

The name of the weight column.

</Param>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` returns the weighted sum of each non-key column except the weight column for each unique value in column `X`.
- `"X", "Y"` returns the weighted sum of each non-key column except the weight column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects.

- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the weighted sum of each non-key column except the weight column for each unique value in column `X`.
- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)), [`ColumnName.of("Y")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the weighted sum of each non-key column except the weight column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data.

- `["X"]` returns the weighted sum of each non-key column except the weight column for each unique value in column `X`.
- `["X", "Y"]` returns the weighted sum of each non-key column except the weight column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns and the weighted sum of every column except the key columns and the weight column. The result column types depend on the types of the weight column and the summed column:

- If the weight column is a floating-point type, all result columns are `double`.
- If the weight column is an integral type (including `char`), integral and `char` input columns produce `long` results and floating-point input columns produce `double` results.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `wsumBy`

Use `wsumBy` when you need the weighted sum of every column except the key columns and the weight column. To sum only some columns, rename the outputs, or combine a weighted sum with [other aggregations](../../../how-to-guides/combined-aggregations.md), use [`AggWSum`](./AggWSum.md) with [`aggBy`](./aggBy.md).

## Examples

In this example, `wsumBy` returns the weighted sum of the `Num1` column, weighted by the `Num2` column, with no key columns.

```groovy order=source,result
source = newTable(
    intCol("Num1", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
    intCol("Num2", 5, 4, 3, 2, 1, 1, 1, 1, 1, 1)
)

result = source.wsumBy("Num2")
```

The result has one row and one column, `Num1`. The result does not include the weight column `Num2`. The weighted sum of `Num1` is 1 × 5 + 2 × 4 + 3 × 3 + 4 × 2 + 5 × 1 + 6 × 1 + 7 × 1 + 8 × 1 + 9 × 1 + 10 × 1 = 75. `Num1` is a `long`, because the weight and the input are `int` columns.

In this example, `wsumBy` returns the weighted sum of the `Num1` column, weighted by the `Num2` column and grouped by the `Letter` column.

```groovy order=source,result
source = newTable(
    stringCol("Letter", "A", "B", "A", "B", "A", "B", "A", "B", "A", "B"),
    intCol("Num1", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
    intCol("Num2", 5, 4, 3, 2, 1, 1, 1, 1, 1, 1)
)

result = source.wsumBy("Num2", "Letter")
```

The result has one row per value of `Letter`. The weighted sum of `Num1` is 1 × 5 + 3 × 3 + 5 × 1 + 7 × 1 + 9 × 1 = 35 for `A` and 2 × 4 + 4 × 2 + 6 × 1 + 8 × 1 + 10 × 1 = 40 for `B`.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`aggBy`](./aggBy.md)
- [`AggWSum`](./AggWSum.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`wavgBy`](./wavgBy.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`wsumBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#wsumBy(java.lang.String))
