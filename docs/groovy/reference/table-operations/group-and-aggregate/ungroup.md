---
title: ungroup
---

`ungroup` is the opposite of the [`groupBy`](./groupBy.md) method. It expands columns containing either Java [arrays](../../query-language/types/arrays.md) or Deephaven [vectors](../../../conceptual/arrays-vs-vectors.md) into one row per element.

> [!CAUTION]
> By default, `ungroup` cannot expand a row whose expanded columns hold [arrays](../../query-language/types/arrays.md) of different lengths, and results in an error. To expand such columns, either:
>
> - Pass `true` for the `nullFill` parameter to pad shorter [arrays](../../query-language/types/arrays.md) with null values.
> - Call `ungroup` once for each column. Each call produces its own result table.
>
> See [Ungroup arrays of different lengths](../../../how-to-guides/grouping-data.md#ungroup-arrays-of-different-lengths).

## Syntax

```groovy syntax
table.ungroup()
table.ungroup(nullFill)
table.ungroup(columnsToUngroup...)
table.ungroup(nullFill, columnsToUngroup...)
table.ungroup(nullFill, columnsToUngroup)
```

## Parameters

<ParamTable>
<Param name="nullFill" type="boolean" optional>

Whether to allow [arrays](../../query-language/types/arrays.md) of different lengths in the same row. When `true`, `ungroup` pads shorter [arrays](../../query-language/types/arrays.md) with null values. When `false`, [arrays](../../query-language/types/arrays.md) in the same row must be the same length, or `ungroup` results in an error. The overloads without `nullFill` use `false`.

</Param>
<Param name="columnsToUngroup" type="String..." optional>

The [array](../../query-language/types/arrays.md) or [vector](../../../conceptual/arrays-vs-vectors.md) column(s) to expand. Naming a column that is not an [array](../../query-language/types/arrays.md) or [vector](../../../conceptual/arrays-vs-vectors.md) column results in an error.

- Omitting the argument expands all [array](../../query-language/types/arrays.md) and [vector](../../../conceptual/arrays-vs-vectors.md) columns from the source table.
- `"X"` expands column `X`.
- `"X", "Y"` expands columns `X` and `Y`.

</Param>
<Param name="columnsToUngroup" type="Collection<? extends ColumnName>" optional>

The [array](../../query-language/types/arrays.md) or [vector](../../../conceptual/arrays-vs-vectors.md) column(s) to expand, as a collection of [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects. This form exists only in the `ungroup(nullFill, columnsToUngroup)` overload. Naming a column that is not an [array](../../query-language/types/arrays.md) or [vector](../../../conceptual/arrays-vs-vectors.md) column results in an error.

- An empty collection expands all [array](../../query-language/types/arrays.md) and [vector](../../../conceptual/arrays-vs-vectors.md) columns from the source table.
- [`ColumnName.from("X")`](/core/javadoc/io/deephaven/api/ColumnName.html#from(java.lang.String...)) expands column `X`.
- [`ColumnName.from("X", "Y")`](/core/javadoc/io/deephaven/api/ColumnName.html#from(java.lang.String...)) expands columns `X` and `Y`.

</Param>
</ParamTable>

## Returns

A new table with one row for each element position in the expanded [array](../../query-language/types/arrays.md) or [vector](../../../conceptual/arrays-vs-vectors.md) columns. The *n*th row created from a source row holds the *n*th element of every expanded column, or a null value where `nullFill` pads a shorter [array](../../query-language/types/arrays.md). `ungroup` repeats the values of each column it does not expand on every row created from the original row. A source row whose expanded [arrays](../../query-language/types/arrays.md) are all null or empty produces no rows.

When the source table is refreshing, the result updates as rows are added, removed, or modified.

## Examples

In this example, [`groupBy`](./groupBy.md) groups the rows by `X`, the key column (sometimes called a grouping column or group-by column) named in `groupByColumns`, and collects the values of each non-key column into a [vector](../../../conceptual/arrays-vs-vectors.md). `ungroup` reverses this operation and expands all [vector](../../../conceptual/arrays-vs-vectors.md) columns into separate rows. The result has the same rows as `source`, ordered by group rather than in their original order.

```groovy order=source,arrayTable,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

arrayTable = source.groupBy("X")

result = arrayTable.ungroup()
```

In this example, [`groupBy`](./groupBy.md) groups the values of each non-key column into a [vector](../../../conceptual/arrays-vs-vectors.md) for each value of `X`. `ungroup` expands only the `Y` [vector](../../../conceptual/arrays-vs-vectors.md), so each element of `Y` becomes a new row. `Number` remains a [vector](../../../conceptual/arrays-vs-vectors.md), repeated in each row created from its group.

```groovy order=source,arrayTable,result
source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "O", "N", "P", "M", "O", "P", "M"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

arrayTable = source.groupBy("X")

result = arrayTable.ungroup("Y")
```

In this example, column `X` holds a three-element [array](../../query-language/types/arrays.md) and column `Z` holds a two-element [array](../../query-language/types/arrays.md). Setting `nullFill` to `true` lets `ungroup` expand both columns. `ungroup` pads the shorter [array](../../query-language/types/arrays.md) with a null value.

```groovy order=source,result
source = emptyTable(1).update("X = new int[]{1, 2, 3}", "Z = new int[]{4, 5}")

result = source.ungroup(true)
```

This example passes the columns to expand as a list of [`ColumnName`](/core/javadoc/io/deephaven/api/ColumnName.html) objects. The `ungroup(nullFill, columnsToUngroup)` overload is the only one that accepts a collection.

```groovy order=result
import io.deephaven.api.ColumnName

source = emptyTable(1).update("X = new int[]{1, 2, 3}", "Z = new int[]{4, 5}", "W = new int[]{7, 8, 9}")

result = source.ungroup(false, ColumnName.from("X", "W"))
```

## Related documentation

- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to group and ungroup data](../../../how-to-guides/grouping-data.md)
- [How to perform single aggregations](../../../how-to-guides/dedicated-aggregations.md)
- [Arrays](../../query-language/types/arrays.md)
- [`emptyTable`](../create/emptyTable.md)
- [`groupBy`](./groupBy.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`ColumnName` Javadoc](/core/javadoc/io/deephaven/api/ColumnName.html)
- [`ungroup` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#ungroup())
