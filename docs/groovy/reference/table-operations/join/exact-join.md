---
title: exactJoin
---

`exactJoin` joins data from a pair of tables — a left and right table — based on a set of match columns (`columnsToMatch`). The values in the match columns form a key, which is used to find the matching row in the right table. A key can consist of multiple match columns.

Match columns can be of any data type, but each left match column must have the same data type as its corresponding right match column. Null key values match each other.

Custom objects used as keys must implement consistent `equals` and `hashCode` methods.

Every row in the left table must match exactly one row in the right table:

- If any left row has no match or more than one match, the operation fails.
- If a later update to either table leaves a left row without exactly one match, the result table reports an error and stops updating.

Right table rows that match no left row are ignored.

If either input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

## When to use

Use `exactJoin` when every left table row must have exactly one matching right table row and any other result is an error.

- To keep left table rows that have no match, use [`naturalJoin`](./natural-join.md). By default, it fills the added columns with null values for those rows.
- To accept more than one match, use [`naturalJoin`](./natural-join.md) with `joinType` set to `FIRST_MATCH` or `LAST_MATCH`, or use [`join`](./join.md) to include every matching row.

## Syntax

```groovy syntax
leftTable.exactJoin(rightTable, columnsToMatch)
leftTable.exactJoin(rightTable, columnsToMatch, columnsToAdd)
```

The three-argument form also accepts `columnsToMatch` as a collection of [`JoinMatch`](/core/javadoc/io/deephaven/api/JoinMatch.html) objects and `columnsToAdd` as a collection of [`JoinAddition`](/core/javadoc/io/deephaven/api/JoinAddition.html) objects. Pass both arguments as strings or both as collections. Strings and collections that name the same columns produce the same result.

Collections are useful when a query builds the column lists in code. To convert a list of strings, pass it to the `from` method of [`JoinMatch`](/core/javadoc/io/deephaven/api/JoinMatch.html) or [`JoinAddition`](/core/javadoc/io/deephaven/api/JoinAddition.html).

## Parameters

<ParamTable>
<Param name="rightTable" type="Table">

The right table. Data from this table is added to the left table.

</Param>
<Param name="columnsToMatch" type="String | Collection<? extends JoinMatch>">

Columns from the left and right tables used to join on.

- `"A = B"` joins when column `A` from the left table matches column `B` from the right table.
- `"X"` joins on column `X` from both the left and right tables. Equivalent to `"X = X"`.
- `"X, A = B"` joins when column `X` matches from both the left and right tables, and when column `A` from the left table matches column `B` from the right table.
- An empty string (`""`) or an empty collection matches every left table row to the right table's single row. The operation fails if the right table does not have exactly one row, unless the left table is empty.

</Param>
<Param name="columnsToAdd" type="String | Collection<? extends JoinAddition>" optional>

The columns from the right table to add to the left table:

- An empty string (`""`), an empty collection, or an omitted argument adds all columns from the right table, except those whose names match a left table column in `columnsToMatch`. A right table match column with a different name, such as `DeptID` in `"DeptNumber = DeptID"`, is added.
- `"X"` adds column `X` from the right table to the left table as column `X`.
- `"Y = X"` adds column `X` from the right table to the left table and renames it to `Y`.

An added column cannot have the same name as a left table column. To avoid a conflict, rename the added column with `"Y = X"`.

</Param>
</ParamTable>

## Returns

A new table containing all of the rows and columns of the left table plus additional columns containing data from the right table. In each row, the added columns contain the values from the matching right table row.

## Examples

The following example joins the left and right tables on the match column `DeptID`.

```groovy test-set=1 order=left,right,result
left = newTable(
    stringCol("LastName", "Rafferty", "Jones", "Steiner", "Robins", "Smith"),
    intCol("DeptID", 31, 33, 33, 34, 34),
    stringCol("Telephone", "(303) 555-0162", "(303) 555-0149", "(303) 555-0184", "(303) 555-0125", ""),
)

right = newTable(
    intCol("DeptID", 31, 33, 34, 35),
    stringCol("DeptName", "Sales", "Engineering", "Clerical", "Marketing"),
    stringCol("DeptTelephone", "(303) 555-0136", "(303) 555-0162", "(303) 555-0175", "(303) 555-0171")
)

result = left.exactJoin(right, "DeptID")
```

The right table's row for `DeptID` 35 matches no left row, so it does not appear in the result. If the left table had a row with a `DeptID` that is not in the right table, such as 36, the operation would fail.

In the following example, both tables have a `Telephone` column, so adding the right table's column under its own name would fail. The `columnsToAdd` argument adds it to the result as `DeptTelephone` instead. The example first uses [`renameColumns`](../select/rename-columns.md) to create the name conflict.

```groovy test-set=1 order=rightRenamed,result
rightRenamed = right.renameColumns("Telephone = DeptTelephone")

result = left.exactJoin(rightRenamed, "DeptID", "DeptName, DeptTelephone = Telephone")
```

The match columns can have different names in the left and right tables. The following example matches the left table's `DeptNumber` column to the right table's `DeptID` column. To perform this match, the `columnsToMatch` argument must name both columns: `"DeptNumber = DeptID"`.

```groovy test-set=1 order=leftRenamed,result
leftRenamed = left.renameColumns("DeptNumber = DeptID")

result = leftRenamed.exactJoin(right, "DeptNumber = DeptID", "DeptName")
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [`intCol`](../create/intCol.md)
- [`join`](./join.md)
- [`naturalJoin`](./natural-join.md)
- [`newTable`](../create/newTable.md)
- [`renameColumns`](../select/rename-columns.md)
- [`stringCol`](../create/stringCol.md)
- [`exactJoin` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#exactJoin(TABLE,java.lang.String))
- [`JoinAddition` Javadoc](/core/javadoc/io/deephaven/api/JoinAddition.html)
- [`JoinMatch` Javadoc](/core/javadoc/io/deephaven/api/JoinMatch.html)
