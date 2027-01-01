---
title: leftOuterJoin
---

`leftOuterJoin` joins data from a left table and a right table based on match columns. The `columnsToMatch` parameter specifies the match columns.

The result contains every row from the left table, which is the first table given. Each left table row is combined with every right table row that has equal values in the match columns. Unlike [`join`](./join.md), `leftOuterJoin` keeps left table rows that have no match, with null values in the columns from the right table.

If either input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

Match columns can be of any data type, but each pair of matched columns must have the same data type. Null key values match each other. Custom objects used as keys must implement consistent `equals` and `hashCode` methods. Java arrays are compared by identity, so two separate arrays with the same elements do not match.

> [!NOTE]
> This table operation is experimental. The API may change in the future.

## When to use

Use `leftOuterJoin` when a left table row can match more than one right table row and the result must keep left table rows that have no match.

- If each left table row has at most one matching right table row, prefer [`naturalJoin`](./natural-join.md), which also keeps left table rows that have no match by default and is likely to perform better.
- To also keep right table rows that have no match, use [`fullOuterJoin`](./full-outer-join.md).

## Syntax

`leftOuterJoin` is a static method of the [`OuterJoinTools`](/core/javadoc/io/deephaven/engine/util/OuterJoinTools.html) class.

```groovy syntax
OuterJoinTools.leftOuterJoin(leftTable, rightTable, columnsToMatch)
OuterJoinTools.leftOuterJoin(leftTable, rightTable, columnsToMatch, columnsToAdd)
OuterJoinTools.leftOuterJoin(leftTable, rightTable, columnsToMatch, columnsToAdd, numRightBitsToReserve)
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

Columns from the left and right tables used to join on. A `String` can hold several comma-separated matches. In a `Collection<String>`, each element is a single match.

- `"A = B"` joins when column `A` from the left table matches column `B` from the right table.
- `"X"` joins on column `X` from both the left and right tables. Equivalent to `"X = X"`.
- `"X, A = B"` or `["X", "A = B"]` joins when column `X` matches from both the left and right tables, and when column `A` from the left table matches column `B` from the right table.
- An empty string (`""`) or an empty collection specifies no match columns, so every left table row is combined with every right table row.

</Param>
<Param name="columnsToAdd" type="String | Collection<String>" optional>

The columns from the right table to add to the left table. A `String` can hold several comma-separated columns. In a `Collection<String>`, each element is a single column. `columnsToMatch` and `columnsToAdd` must have the same type.

- An empty string (`""`) or an empty collection adds all columns from the right table to the left table, except right table columns whose names match a left table column in `columnsToMatch`. Omitting the argument has the same effect.
- `"X"` adds column `X` from the right table to the left table as column `X`.
- `"Y = X"` adds column `X` from the right table to the left table and renames it to `Y`.
- `"X, Y = Z"` or `["X", "Y = Z"]` adds columns `X` and `Z` from the right table to the left table and renames `Z` to `Y`.

An error occurs if an added column has the same name as a left table column. Rename the column to avoid the conflict.

</Param>
<Param name="numRightBitsToReserve" type="int" optional>

The number of bits of each result [row key](../../../conceptual/table-update-model.md#describing-table-updates) to reserve for the matching right table row. A result row key has 63 usable bits. The high bits hold the left table row's key, and the low bits identify the matching right table row.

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

A new table containing all rows from the left table and matching rows from the right table. Each row has all of the left table's columns plus the columns added from the right table. If a left table row matches several right table rows, the result includes every matching combination. A left table row with no matching right table rows is included once, with null values in the columns from the right table. Rows are in left table order. Rows that share a left table row are in right table order.

If no match columns are specified, every combination of left and right table rows is included. If the right table is empty, each left table row is still included once, with null values in the columns from the right table.

On [ticking tables](../../../conceptual/table-update-model.md), this operation causes tick expansion: a change to one input row can change several result rows.

## Examples

The following example creates two source tables and performs a `leftOuterJoin` on them. It omits the `columnsToAdd` argument, so all columns from the `right` table except the match column `I` are added to `result`.

```groovy order=left,right,result
import io.deephaven.engine.util.TableTools
import io.deephaven.engine.util.OuterJoinTools

left = TableTools.emptyTable(10).update("I = ii % 5 + 1", "A = `left` + ii")
right = TableTools.emptyTable(10).update("I = ii % 3", "B = `right` + ii", "C = Math.sin(I)")

result = OuterJoinTools.leftOuterJoin(left, right, "I")
```

Each `left` row where `I` is 1 or 2 matches three `right` rows, so it appears three times in `result`. The `left` rows where `I` is 3, 4, or 5 have no match, so they appear once, with null values in `B` and `C`. The `right` rows where `I` is 0 match no `left` row and do not appear.

The following example creates two source tables and performs a `leftOuterJoin` on them. It specifies only `C` in the `columnsToAdd` argument, so `C` is the only column from the `right` table that is added to `result`.

```groovy order=left,right,result
import io.deephaven.engine.util.TableTools
import io.deephaven.engine.util.OuterJoinTools

left = TableTools.emptyTable(10).update("I = ii % 5 + 1", "A = `left` + ii")
right = TableTools.emptyTable(10).update("I = ii % 3", "B = `right` + ii", "C = Math.sin(I)")

result = OuterJoinTools.leftOuterJoin(left, right, "I", "C")
```

The example below shows how to [join tables on match columns with different names](../../../how-to-guides/joins-exact-relational.md#match-columns-with-different-names) and [rename joined columns](../../../how-to-guides/joins-exact-relational.md#rename-joined-columns) when performing a `leftOuterJoin`. Both tables have a column named `Y`, so adding `Y` from the `right` table without renaming it would cause a name conflict.

```groovy order=left,right,result
import io.deephaven.engine.util.TableTools
import io.deephaven.engine.util.OuterJoinTools

left = TableTools.emptyTable(10).update("X1 = ii % 5 + 1", "Y = Math.sin(X1)")
right = TableTools.emptyTable(10).update("X2 = ii % 3", "Y = Math.cos(X2)")

result = OuterJoinTools.leftOuterJoin(left, right, "X1 = X2", "Z = Y")
```

The result does not include `X2`, because `columnsToAdd` lists only `Y`. Where `X1` is 3, 4, or 5, no `right` row matches, so `Z` is null.

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Configuration properties](../../../how-to-guides/configuration/configuration-properties.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [`emptyTable`](../create/emptyTable.md)
- [`flatten`](../create/flatten.md)
- [`fullOuterJoin`](./full-outer-join.md)
- [`join`](./join.md)
- [`naturalJoin`](./natural-join.md)
- [`update`](../select/update.md)
- [`leftOuterJoin` Javadoc](/core/javadoc/io/deephaven/engine/util/OuterJoinTools.html#leftOuterJoin(io.deephaven.engine.table.Table,io.deephaven.engine.table.Table,java.util.Collection))
- [`OuterJoinTools` Javadoc](/core/javadoc/io/deephaven/engine/util/OuterJoinTools.html)
- [`OutOfKeySpaceException` Javadoc](/core/javadoc/io/deephaven/engine/exceptions/OutOfKeySpaceException.html)
