---
title: avgBy
---

`avgBy` groups a table by its key columns — the columns named in `groupByColumns`, sometimes called grouping columns or group-by columns — and returns the average (mean) of each non-key column for each group. It ignores null values.

> [!CAUTION]
> `avgBy` supports numeric columns (`byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, and `BigDecimal`) and `char` columns. A non-key column of any other type, such as a string column, throws an error. Key columns can be of any type except an array type, such as `int[]`.

## Syntax

```groovy syntax
table.avgBy()
table.avgBy(String... groupByColumns)
table.avgBy(ColumnName... groupByColumns)
table.avgBy(Collection<String> groupByColumns)
```

## Parameters

Call `avgBy` with no arguments to return the average of every column in the table.

<ParamTable>
<Param name="groupByColumns" type="String...">

The column(s) by which to group data.

- `"X"` returns the average of each non-key column for each unique value in column `X`.
- `"X", "Y"` returns the average of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="ColumnName...">

The column(s) by which to group data, as [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects.

- [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the average of each non-key column for each unique value in column `X`.
- [`ColumnName.of("X"), ColumnName.of("Y")`](/core/javadoc/io/deephaven/api/ColumnName.html#of(java.lang.String)) returns the average of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumns" type="Collection<String>">

The column(s) by which to group data, as a single collection of column names.

- `["X"]` returns the average of each non-key column for each unique value in column `X`.
- `["X", "Y"]` returns the average of each non-key column for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row per group, containing the key columns followed by the average of each non-key column. The average is a `double` for numeric primitive and `char` columns, and a `BigDecimal` for `BigInteger` and `BigDecimal` columns. A `BigDecimal` average is rounded half up to the number of decimal places in the group's sum, so the average of the `BigInteger` values 1 and 2 is 2. If every value in a group is null, the average for that group is null. With no key columns, the table has a single row, or no rows if the source table is empty.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `avgBy`

`avgBy` computes the average of every non-key column. To average only some columns, either remove the other columns with [`dropColumns`](../select/drop-columns.md) before calling `avgBy`, as the first two examples below do, or use [`aggBy`](./aggBy.md) with [`AggAvg`](./AggAvg.md). Use `aggBy` to combine the average with [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single operation.

## Examples

In this example, `avgBy` has no key columns, so it returns one row that holds the average of `Number`. Because `avgBy` cannot average the string columns `X` and `Y`, [`dropColumns`](../select/drop-columns.md) removes these columns first.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.dropColumns("X", "Y").avgBy()
```

In this example, `avgBy` groups by `X` and returns the average of `Number` for each unique value of `X`. Because `avgBy` cannot average the string column `Y`, [`dropColumns`](../select/drop-columns.md) removes this column first.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.dropColumns("Y").avgBy("X")
```

In this example, `avgBy` groups by `X` and `Y` and returns the average of `Number` for each unique combination of `X` and `Y`. Because both string columns are key columns, this example does not need [`dropColumns`](../select/drop-columns.md).

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.avgBy("X", "Y")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform multi-aggregations](../../../how-to-guides/combined-aggregations.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`AggAvg`](./AggAvg.md)
- [`aggBy`](./aggBy.md)
- [`dropColumns`](../select/drop-columns.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`avgBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#avgBy(java.lang.String...))
