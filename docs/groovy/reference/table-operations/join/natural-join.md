---
title: naturalJoin
---

`naturalJoin` joins data from a pair of tables — a left and right table — based upon match columns. The match columns establish key identifiers in the left table that are used to find data in the right table.

Match columns can be of any data type. Null key values match each other.

Values in columns of Java objects, such as strings and `BigDecimal` values, match when Java's `equals` method returns true. For example, the `BigDecimal` values `1.0` and `1.00` do not match, because `equals` compares their scale. Custom objects used as keys must implement consistent `equals` and `hashCode` methods.

The output table contains all of the rows and columns of the left table plus additional columns containing data from the right table. By default:

- If a left table row has no match in the right table, the added columns contain null values for that row.
- If a left table row matches more than one right table row, the operation fails.
- If a later update gives a left table row more than one match, the result table reports an error and stops updating.

If either input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

Use the `joinType` parameter to change how missing and duplicate matches are handled.

## When to use

Use `naturalJoin` when each left table row needs data from at most one right table row.

- To include every matching right table row, use [`join`](./join.md). It drops left table rows that have no match.
- To require exactly one match for every left table row, use [`exactJoin`](./exact-join.md).

## Syntax

```groovy syntax
leftTable.naturalJoin(rightTable, columnsToMatch)
leftTable.naturalJoin(rightTable, columnsToMatch, joinType)
leftTable.naturalJoin(rightTable, columnsToMatch, columnsToAdd)
leftTable.naturalJoin(rightTable, columnsToMatch, columnsToAdd, joinType)
```

The forms with `columnsToAdd` also accept `columnsToMatch` as a collection of [`JoinMatch`](/core/javadoc/io/deephaven/api/JoinMatch.html) objects and `columnsToAdd` as a collection of [`JoinAddition`](/core/javadoc/io/deephaven/api/JoinAddition.html) objects. Pass both arguments as strings or both as collections.

Collections are useful when a query builds the column lists in code. To convert a list of strings, pass it to the `from` method of [`JoinMatch`](/core/javadoc/io/deephaven/api/JoinMatch.html) or [`JoinAddition`](/core/javadoc/io/deephaven/api/JoinAddition.html).

## Parameters

<ParamTable>
<Param name="rightTable" type="Table">

The right table. Data from this table is added to the left table.

</Param>
<Param name="columnsToMatch" type="String | Collection<? extends JoinMatch>">

Columns from the left and right tables used to join on. Each pair of matched columns must have the same data type.

- `"A = B"` joins when column `A` from the left table matches column `B` from the right table.
- `"X"` joins on column `X` from both the left and right tables. Equivalent to `"X = X"`.
- `"X, A = B"` joins when column `X` matches from both the left and right tables, and when column `A` from the left table matches column `B` from the right table.
- An empty string (`""`) or an empty collection treats every right table row as a match for every left table row. If the right table has more than one row, set `joinType` to `FIRST_MATCH` or `LAST_MATCH`.

</Param>
<Param name="columnsToAdd" type="String | Collection<? extends JoinAddition>" optional>

The columns from the right table to add to the left table:

- An empty string (`""`) or an empty collection adds all columns from the right table to the left table, except right table columns whose names match a left table column in `columnsToMatch`. Omitting `columnsToAdd` has the same effect.
- `"X"` adds column `X` from the right table to the left table as column `X`.
- `"Y = X"` adds column `X` from the right table to the left table and renames it to `Y`.

An added column cannot have the same name as a left table column. To avoid a conflict, rename the added column with `"Y = X"`.

</Param>
<Param name="joinType" type="NaturalJoinType" optional>

How to handle duplicate and missing keys in the right table. The default is `ERROR_ON_DUPLICATE`.

The following [`NaturalJoinType`](/core/javadoc/io/deephaven/api/NaturalJoinType.html) options are available:

- `ERROR_ON_DUPLICATE`: Throw an error if a left table row matches more than one right table row. Duplicate right table keys that match no left table row do not cause an error.
- `FIRST_MATCH`: Match the first right table row and ignore later duplicates.
- `LAST_MATCH`: Match the last right table row and ignore earlier duplicates.
- `EXACTLY_ONE_MATCH`: Match exactly one right table row. Throw an error if a left table row has no match or more than one match. This is equivalent to [`exactJoin`](./exact-join.md).

For most right tables, `FIRST_MATCH` and `LAST_MATCH` are equivalent to calling [`firstBy`](../group-and-aggregate/firstBy.md) or [`lastBy`](../group-and-aggregate/lastBy.md) on the right table's key columns before joining.

The exception is a right table that is a [blink table](../../../conceptual/table-types.md#specialization-3-blink):

- `naturalJoin` matches only the rows from the current update cycle.
- [`firstBy`](../group-and-aggregate/firstBy.md) and [`lastBy`](../group-and-aggregate/lastBy.md) cover [all rows seen since the aggregation started](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables).

To keep matches across cycles, call [`firstBy`](../group-and-aggregate/firstBy.md) or [`lastBy`](../group-and-aggregate/lastBy.md) on the right table's key columns before joining.

</Param>
</ParamTable>

## Returns

A new table containing all of the rows and columns of the left table, plus additional columns containing data from the right table. In each row, the added columns contain the values from the matching right table row. The `joinType` parameter controls what happens when a left table row has no match or more than one match.

## Examples

The following example joins the left and right tables on the match column `DeptID`. The `DeptID` values for Rogers and DelaCruz have no match in the right table, so the added columns contain null values in those rows.

```groovy order=left,right,result
left = newTable(
    stringCol("LastName", "Rafferty", "Jones", "Steiner", "Robins", "Smith", "Rogers", "DelaCruz"),
    intCol("DeptID", 31, 33, 33, 34, 34, 36, NULL_INT),
    stringCol("Telephone", "(303) 555-0162", "(303) 555-0149", "(303) 555-0184", "(303) 555-0125", "", "", "(303) 555-0160")
)

right = newTable(
    intCol("DeptID", 31, 33, 34, 35),
    stringCol("DeptName", "Sales", "Engineering", "Clerical", "Marketing"),
    stringCol("DeptTelephone", "(303) 555-0136", "(303) 555-0162", "(303) 555-0175", "(303) 555-0171")
)

result = left.naturalJoin(right, "DeptID")
```

If a column added from the right table has the same name as a left table column, the join fails with a name conflict. To avoid the conflict, give the column a new name in the `columnsToAdd` argument. The following example renames the right table's `Telephone` column to `DeptTelephone`.

```groovy order=left,right,result
left = newTable(
    stringCol("LastName", "Rafferty", "Jones", "Steiner", "Robins", "Smith", "Rogers", "DelaCruz"),
    intCol("DeptID", 31, 33, 33, 34, 34, 36, NULL_INT),
    stringCol("Telephone", "(303) 555-0162", "(303) 555-0149", "(303) 555-0184", "(303) 555-0125", "", "", "(303) 555-0160")
)

right = newTable(
    intCol("DeptID", 31, 33, 34, 35),
    stringCol("DeptName", "Sales", "Engineering", "Clerical", "Marketing"),
    stringCol("Telephone", "(303) 555-0136", "(303) 555-0162", "(303) 555-0175", "(303) 555-0171")
)

result = left.naturalJoin(right, "DeptID", "DeptName, DeptTelephone = Telephone")
```

In some cases, the match columns have different names in the left and right tables. In the following example, the `DeptNumber` column in the left table corresponds to the `DeptID` column in the right table. To match them, the `columnsToMatch` argument names both columns, with the left table's column first: `"DeptNumber = DeptID"`.

```groovy order=left,right,result
left = newTable(
    stringCol("LastName", "Rafferty", "Jones", "Steiner", "Robins", "Smith", "Rogers", "DelaCruz"),
    intCol("DeptNumber", 31, 33, 33, 34, 34, 36, NULL_INT),
    stringCol("Telephone", "(303) 555-0162", "(303) 555-0149", "(303) 555-0184", "(303) 555-0125", "", "", "(303) 555-0160")
)

right = newTable(
    intCol("DeptID", 31, 33, 34, 35),
    stringCol("DeptName", "Sales", "Engineering", "Clerical", "Marketing"),
    stringCol("Telephone", "(303) 555-0136", "(303) 555-0162", "(303) 555-0175", "(303) 555-0171")
)

result = left.naturalJoin(right, "DeptNumber = DeptID", "DeptName, DeptTelephone = Telephone")
```

To handle duplicate right table rows, specify the `joinType` parameter. In the following example, each key appears twice in the right table. `FIRST_MATCH` matches the first right table row for each key, and `LAST_MATCH` matches the last.

```groovy order=left,right,resultFirst,resultLast
import io.deephaven.api.NaturalJoinType

left = emptyTable(5).update("LeftKey = ii % 5", "LeftIndex = ii")
right = emptyTable(10).update("RightKey = ii % 5", "RightIndex = ii")

resultFirst = left.naturalJoin(right, "LeftKey = RightKey", NaturalJoinType.FIRST_MATCH)
resultLast = left.naturalJoin(right, "LeftKey = RightKey", NaturalJoinType.LAST_MATCH)
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [`emptyTable`](../create/emptyTable.md)
- [`exactJoin`](./exact-join.md)
- [`firstBy`](../group-and-aggregate/firstBy.md)
- [`intCol`](../create/intCol.md)
- [`join`](./join.md)
- [`lastBy`](../group-and-aggregate/lastBy.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`JoinAddition` Javadoc](/core/javadoc/io/deephaven/api/JoinAddition.html)
- [`JoinMatch` Javadoc](/core/javadoc/io/deephaven/api/JoinMatch.html)
- [`naturalJoin` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#naturalJoin(TABLE,java.lang.String))
- [`NaturalJoinType` Javadoc](/core/javadoc/io/deephaven/api/NaturalJoinType.html)
