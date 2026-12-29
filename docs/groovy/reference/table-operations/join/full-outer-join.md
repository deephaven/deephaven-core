---
title: fullOuterJoin
---

`fullOuterJoin` joins data from a left table and a right table based on match columns. The `columnsToMatch` parameter specifies the match columns. Rows match when their values in the match columns are equal. Null key values match each other.

The result contains every row from both tables. Where a row has no match in the other table, the columns that only the other table provides are null. If either input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

Match columns can be of any data type except Java arrays. Each left match column must have the same data type as its corresponding right match column. Custom objects used as keys must implement consistent `equals` and `hashCode` methods.

> [!NOTE]
> This table operation is experimental. The API may change in the future.

## When to use

Use `fullOuterJoin` when the result must keep the rows from both tables that have no match.

- To keep unmatched rows from the left table only, use [`leftOuterJoin`](./left-outer-join.md).
- To leave out unmatched rows from both tables, use [`join`](./join.md).

## Syntax

`fullOuterJoin` is a static method of the [`OuterJoinTools`](/core/javadoc/io/deephaven/engine/util/OuterJoinTools.html) class that takes both tables as arguments.

```groovy syntax
OuterJoinTools.fullOuterJoin(leftTable, rightTable, columnsToMatch)
OuterJoinTools.fullOuterJoin(leftTable, rightTable, columnsToMatch, columnsToAdd)
OuterJoinTools.fullOuterJoin(leftTable, rightTable, columnsToMatch, columnsToAdd, numRightBitsToReserve)
```

## Parameters

<ParamTable>
<Param name="leftTable" type="Table">

The left table from which data is joined.

</Param>
<Param name="rightTable" type="Table">

The right table from which data is joined.

</Param>
<Param name="columnsToMatch" type="String | Collection<String>">

Columns from the left and right tables used to join on. A `String` can hold several comma-separated matches. Each element of a `Collection<String>` is a single match.

- `"A = B"` joins when column `A` from the left table matches column `B` from the right table.
- `"X"` joins on column `X` from both the left and right tables. Equivalent to `"X = X"`.
- `"X, A = B"` or `["X", "A = B"]` joins when column `X` matches from both the left and right tables, and when column `A` from the left table matches column `B` from the right table.
- An empty string (`""`) or an empty collection joins every combination of left and right table rows.

</Param>
<Param name="columnsToAdd" type="String | Collection<String>" optional>

The columns from the right table to add to the left table. A `String` can hold several comma-separated columns. Each element of a `Collection<String>` is a single column. `columnsToMatch` and `columnsToAdd` must have the same type.

- If this argument is omitted or is an empty string (`""`) or an empty collection, all columns from the right table are added to the left table, except right table columns whose names match a left table column in `columnsToMatch`.
- `"X"` adds column `X` from the right table to the left table as column `X`.
- `"Y = X"` adds column `X` from the right table to the left table and renames it to `Y`.
- `"X, Y = Z"` or `["X", "Y = Z"]` adds columns `X` and `Z` from the right table to the left table and renames `Z` to `Y`.

The join fails if an added column has the same name as a left table column. To avoid this, rename the column, as in `"Y = X"`.

</Param>
<Param name="numRightBitsToReserve" type="int" optional>

The number of bits of each result [row key](../../../conceptual/table-update-model.md#describing-table-updates) to reserve for the matching right table row. A result row key has 63 usable bits. In rows from the left table, the high bits hold the left table row's key, and the low bits identify the matching right table row. Unmatched right table rows have row keys after those rows.

The value must be from 1 to 62. If this argument is omitted, the join uses the value of the `CrossJoinHelper.numRightBitsToReserve` [configuration property](../../../how-to-guides/configuration/configuration-properties.md). That property defaults to 10.

The setting does not change the result's data or row order. It affects how often existing rows move to new row keys and whether the keys fit in the available bits:

- If the right table is ticking and a group of matching right table rows outgrows the reserved bits, the join reserves more bits and shifts the existing result rows to new row keys. Reserving enough bits for the largest group avoids this.
- If the largest group is small, reserving fewer bits leaves more bits for the left table's row keys.
- If there are no match columns, the number of bits needed for the right table rows depends on the right table's largest row key, not its number of rows. If the right table's row keys are sparse, call [`flatten`](../create/flatten.md) on it before the join.
- The join fails with an [`OutOfKeySpaceException`](/core/javadoc/io/deephaven/engine/exceptions/OutOfKeySpaceException.html) if the bits needed for the left table's largest row key plus the bits used for the right table rows exceed 63. If a later update causes this, the result table reports an error and stops updating. If the left table's row keys are sparse, call [`flatten`](../create/flatten.md) on it before the join.

A join whose result can never change, such as a join of two [static tables](../../../conceptual/table-types.md#static-tables), ignores `numRightBitsToReserve` and uses just enough bits for its right table rows.

When `numRightBitsToReserve` is specified, `columnsToMatch` and `columnsToAdd` must be `String` values, not collections.

</Param>
</ParamTable>

## Returns

A new table containing all rows from the left and right tables.

- A row that has no match in the other table is included once, with null values in the columns from the other table.
- If there are multiple matches between a row from the left table and rows from the right table, all matching combinations are included.
- Rows from the left table come first, in left table order. Rows that share a left table row are in right table order. Unmatched right table rows follow, in right table order.
- If a match column has the same name in both tables, the result has one column with that name, and it holds the key in every row.
- If the match columns have different names, as in `"X1 = X2"`, unmatched right table rows have a null `X1`. Their key appears only in `X2`.
  - By default, the result includes `X2`.
  - If `columnsToAdd` is specified, include `X2` in it to keep the key for those rows.
- If no match columns are specified, every combination of left and right table rows is included. If one table is empty, each row of the other table is included once with null values in the columns from the empty table.

On [ticking tables](../../../conceptual/table-update-model.md), this operation causes tick expansion: a change to one input row can change several result rows.

## Examples

The following example creates two source tables and performs a `fullOuterJoin` on them. It omits the `columnsToAdd` argument, so all columns from the `right` table except the match column `I` are added to `result`.

```groovy order=left,right,result
import io.deephaven.engine.util.TableTools
import io.deephaven.engine.util.OuterJoinTools

left = TableTools.emptyTable(10).update("I = ii % 5 + 1", "A = `left` + ii")
right = TableTools.emptyTable(10).update("I = ii % 3", "B = `right` + ii", "C = Math.sin(I)")

result = OuterJoinTools.fullOuterJoin(left, right, "I")
```

Each `left` row where `I` is 1 or 2 matches three `right` rows, so it appears three times in `result`. The rows where `I` is 3, 4, or 5 have no match in `right`, so `B` and `C` are null. The rows where `I` is 0 have no match in `left`, so `A` is null.

The following example creates two source tables and performs a `fullOuterJoin` on them. It specifies only `C` in the `columnsToAdd` argument, so `C` is the only column from the `right` table that is added to `result`.

```groovy order=left,right,result
import io.deephaven.engine.util.TableTools
import io.deephaven.engine.util.OuterJoinTools

left = TableTools.emptyTable(10).update("I = ii % 5 + 1", "A = `left` + ii")
right = TableTools.emptyTable(10).update("I = ii % 3", "B = `right` + ii", "C = Math.sin(I)")

result = OuterJoinTools.fullOuterJoin(left, right, "I", "C")
```

The example below shows how to [join tables on match columns with different names](../../../how-to-guides/joins-exact-relational.md#match-columns-with-different-names) and [rename joined columns](../../../how-to-guides/joins-exact-relational.md#rename-joined-columns) when performing a `fullOuterJoin`. Both tables have a column named `Y`, so adding `Y` from the `right` table without renaming it would cause a name conflict.

```groovy order=left,right,result
import io.deephaven.engine.util.TableTools
import io.deephaven.engine.util.OuterJoinTools

left = TableTools.emptyTable(10).update("X1 = ii % 5 + 1", "Y = Math.sin(X1)")
right = TableTools.emptyTable(10).update("X2 = ii % 3", "Y = Math.cos(X2)")

result = OuterJoinTools.fullOuterJoin(left, right, "X1 = X2", "X2, Z = Y")
```

The rows where `X2` is 0 have no match in `left`, so `X1` and `Y` are null. Because `X2` is in `columnsToAdd`, the `result` table still shows the key for those rows.

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [Configuration properties](../../../how-to-guides/configuration/configuration-properties.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [`emptyTable`](../create/emptyTable.md)
- [`flatten`](../create/flatten.md)
- [`join`](./join.md)
- [`leftOuterJoin`](./left-outer-join.md)
- [`update`](../select/update.md)
- [`OuterJoinTools` Javadoc](/core/javadoc/io/deephaven/engine/util/OuterJoinTools.html)
- [`OutOfKeySpaceException` Javadoc](/core/javadoc/io/deephaven/engine/exceptions/OutOfKeySpaceException.html)
