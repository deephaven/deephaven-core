---
title: absSumBy
---

`absSumBy` groups a table by its key columns (sometimes called grouping columns or group-by columns), which are the columns named in `groupByColumns`, and returns the absolute sum of each non-key column for each group. The absolute sum is the sum of the absolute values in a column, not the absolute value of the column's sum. It ignores null values. If every value in a group is null, the absolute sum for that group is null. For a Boolean column, the absolute sum is the number of `true` values in each group.

> [!CAUTION]
> `absSumBy` supports numeric columns (`byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, and `BigDecimal`), `char` columns, and Boolean columns. A non-key column of any other type, such as a string column, throws an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```groovy syntax
table.absSumBy()
table.absSumBy(String... groupByColumns)
table.absSumBy(ColumnName... groupByColumns)
table.absSumBy(Collection<String> groupByColumns)
```

## Parameters

Call `absSumBy` with no arguments to return the absolute sum of every column in the table.

<ParamTable>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` returns the absolute sum of each non-key column for each unique value in column `X`.
- `"X", "Y"` returns the absolute sum of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects.

- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the absolute sum of each non-key column for each unique value in column `X`.
- [`ColumnName.of("X"), ColumnName.of("Y")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the absolute sum of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data, as a single collection of column names.

- `["X"]` returns the absolute sum of each non-key column for each unique value in column `X`.
- `["X", "Y"]` returns the absolute sum of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table containing the absolute sum for each group. Integer, `char`, and Boolean columns produce `long` results. `float`, `double`, `BigInteger`, and `BigDecimal` columns keep their type. With no key columns, the result has a single row, or no rows if the source table is empty.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## Examples

In this example, `absSumBy` returns the absolute sum of each column over the whole table.

```groovy order=source,result
source = newTable(
    intCol("Number1", 100, -44, 49, 11, -66, 50, 29, 18, -70),
    intCol("Number2", -55, 76, 20, 130, 230, -50, 73, 137, 214),
)

result = source.absSumBy()
```

The absolute sum of `Number1` is 437, while its plain sum is 77, because each negative value adds its magnitude instead of subtracting it.

In this example, `absSumBy` returns the absolute sum as grouped by `X`. Because the absolute sum cannot be computed for the string column `Y`, the example removes it with [`dropColumns`](../select/drop-columns.md) before calling `absSumBy`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number1", 100, -44, 49, 11, -66, 50, 29, 18, -70),
    intCol("Number2", -55, 76, 20, 130, 230, -50, 73, 137, 214),
)

result = source.dropColumns("Y").absSumBy("X")
```

In this example, `absSumBy` returns the absolute sum as grouped by both `X` and `Y`. Because `Y` is now a key column, it does not need to be dropped.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number1", 100, -44, 49, 11, -66, 50, 29, 18, -70),
    intCol("Number2", -55, 76, 20, 130, 230, -50, 73, 137, 214),
)

result = source.absSumBy("X", "Y")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`aggBy`](./aggBy.md)
- [`AggAbsSum`](./AggAbsSum.md)
- [`dropColumns`](../select/drop-columns.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`absSumBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#absSumBy(java.lang.String...))
