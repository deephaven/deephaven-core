---
title: headBy
---

`headBy` returns the first `nRows` rows for each group.

A group is each unique value, or unique combination of values, in the key columns. The key columns are the columns named in `groupByColumnNames`, and they are sometimes called grouping columns or group-by columns.

## Syntax

```groovy syntax
table.headBy(long nRows, String... groupByColumnNames)
table.headBy(long nRows, Collection<String> groupByColumnNames)
```

## Parameters

<ParamTable>
<Param name="nRows" type="long">

The number of rows to return for each group. Must be greater than zero.

</Param>
<Param name="groupByColumnNames" type="String...">

The column(s) by which to group data.

- Passing no column names treats the entire table as a single group and returns its first `nRows` rows.
- `"X"` returns the first `nRows` rows for each unique value in column `X`.
- `"X", "Y"` returns the first `nRows` rows for each unique combination of values in columns `X` and `Y`.

</Param>
<Param name="groupByColumnNames" type="Collection<String>">

The column(s) by which to group data, as a single collection of column names.

- An empty collection treats the entire table as a single group and returns its first `nRows` rows.
- `["X"]` returns the first `nRows` rows for each unique value in column `X`.
- `["X", "Y"]` returns the first `nRows` rows for each unique combination of values in columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table containing the first `nRows` rows of each group:

- A group with fewer than `nRows` rows contributes all of its rows.
- Rows of the same group are adjacent. Groups appear in the order their first row appears in the source table; on a refreshing table, a group that first appears in a later update is placed after the existing groups.
- Within each group, rows keep their source order.
- The key columns come first, followed by the non-key columns in source order.
- If the source table is empty, the result has no rows.

When the source table is refreshing, the result updates as rows are added, removed, or modified, so each group always shows its current first `nRows` rows.

Calling `headBy` on a [blink table](../../../conceptual/table-types.md#unsupported-operations) throws an error. To keep the first rows of each group across update cycles, convert the table with [`blinkToAppendOnly`](../create/blink-to-append-only.md) first.

## When to use `headBy`

Use `headBy` to keep more than one leading row per group. To keep exactly one row per group, use [`firstBy`](./firstBy.md). To keep the first rows of the whole table without grouping, use [`head`](../filter/head.md).

## Examples

In this example, `headBy` returns the first two rows for each unique value in column `X`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "A", "B", "A", "B", "B", "B"),
    stringCol("Y", "M", "M", "M", "N", "M", "M", "M", "M", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.headBy(2, "X")
```

The result lists the first two `A` rows, then the first two `B` rows, rather than following the interleaved order of the source table.

In this example, `headBy` returns the first two rows for each unique combination of values in columns `X` and `Y`.

```groovy order=source,result
source = newTable(
    stringCol("X", "A", "B", "A", "A", "B", "A", "B", "B", "B"),
    stringCol("Y", "M", "M", "M", "N", "M", "M", "M", "M", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.headBy(2, "X", "Y")
```

The group where `X` is `A` and `Y` is `N` has only one row, so the result contains that one row rather than two. That group comes last because its key first appears in the fourth source row, after the first `B` row.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [`aggBy`](./aggBy.md)
- [`blinkToAppendOnly`](../create/blink-to-append-only.md)
- [`firstBy`](./firstBy.md)
- [`head`](../filter/head.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`tailBy`](./tailBy.md)
- [`headBy` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#headBy(long,java.lang.String...))

<!-- TODO: https://github.com/deephaven/deephaven-core/issues/778 -->
