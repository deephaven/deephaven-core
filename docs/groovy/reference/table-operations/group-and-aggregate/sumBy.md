---
title: sumBy
---

`sumBy` groups a table by the key columns (sometimes called grouping columns or group-by columns), which are the columns named in `groupByColumns`, and returns the total sum of each non-key column for each group.

`sumBy` ignores null values, and a group whose values are all null has a null sum. For a Boolean column, the sum is the number of `true` values in each group.

> [!CAUTION]
> `sumBy` supports numeric columns (`byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, and `BigDecimal`), `char` columns, and Boolean columns. A non-key column of any other type, such as a string column, results in an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```groovy syntax
table.sumBy()
table.sumBy(String... groupByColumns)
table.sumBy(ColumnName... groupByColumns)
table.sumBy(Collection<String> groupByColumns)
```

## Parameters

Calling `sumBy` with no arguments returns a single row with the total sum of every column in the table, or no rows if the source table is empty.

<ParamTable>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` returns the total sum of each non-key column for each unique value in column `X`.
- `"X", "Y"` returns the total sum of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects, for example [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)).

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data, as a single collection of column names. For example, `["X"]` or `["X", "Y"]`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns and the sum of each non-key column. Sums of `byte`, `short`, `int`, `long`, `char`, and Boolean columns are `long`. Sums of `float`, `double`, `BigInteger`, and `BigDecimal` columns keep the input type. When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `sumBy`

`sumBy` computes the sum of every non-key column. To sum only some columns, use one of these:

- Remove the other columns with [`dropColumns`](../select/drop-columns.md) before calling `sumBy`, as the first two examples below do.
- Use [`aggBy`](./aggBy.md) with [`AggSum`](./AggSum.md).

Use [`aggBy`](./aggBy.md) to combine the sum with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation.

## Examples

In this example, `sumBy` returns the sum of `Number` across the whole table. Because `sumBy` cannot sum the string columns `X` and `Y`, the example removes them with [`dropColumns`](../select/drop-columns.md) before calling `sumBy`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.dropColumns("X", "Y").sumBy()
```

In this example, `sumBy` returns the sum of `Number` for each unique value in `X`. Because `sumBy` cannot sum the string column `Y`, the example removes it with [`dropColumns`](../select/drop-columns.md) before calling `sumBy`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.dropColumns("Y").sumBy("X")
```

In this example, `sumBy` returns the sum of `Number` for each unique combination of values in `X` and `Y`. This example drops no columns, because `X` and `Y` are both key columns and `Number` is the only column left to sum.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.sumBy("X", "Y")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`aggBy`](./aggBy.md)
- [`AggSum`](./AggSum.md)
- [`dropColumns`](../select/drop-columns.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`sumBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#sumBy(java.lang.String...))
