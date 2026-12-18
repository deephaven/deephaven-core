---
title: Multi-join
---

The multi-join feature performs a [natural join](./natural-join.md) on multiple tables in one operation. The result has one row for each distinct key found in any input table, with the columns from every input table added to that row. Missing and duplicate keys are handled as follows:

- If an input table has no matching row for a key, the columns from that table are null in the result.
- If an input table has more than one row for a key, the operation fails.
- If a later update gives an input table more than one row for a key, the result table reports an error and stops updating.

If any input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

Key columns and added columns must meet these requirements:

- Each key column must have the same data type in every input table. Null key values match each other.
- Each column added to the result must have a unique name that differs from the names of the result's key columns.

Custom objects used as keys must implement consistent `equals` and `hashCode` methods.

Use [`MultiJoinInput`](./MultiJoinInput.md) objects when the key columns have different names in different tables, or to rename or leave out non-key columns.

Unlike most table operations, multi-join is not a method of the [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) interface. Call the static method [`MultiJoinFactory.of`](/core/javadoc/io/deephaven/engine/table/MultiJoinFactory.html) with the key columns followed by the tables, or with [`MultiJoinInput`](./MultiJoinInput.md) objects.

## When to use

Use a multi-join to combine tables when no single table contains every key. A chain of [`naturalJoin`](./natural-join.md) calls keeps only the keys in the first table.

## Syntax

```groovy syntax
MultiJoinFactory.of(keys, inputTables...)
MultiJoinFactory.of(columnsToMatch, inputTables...)
MultiJoinFactory.of(multiJoinInputs...)
```

## Parameters

<ParamTable>
<Param name="keys" type="String[]">

A `String` array containing the key columns, e.g., `["Key1", "Key2"] as String[]`. Each entry can be a column name common to every input table, or an equality expression that renames the key column in the result, e.g., `"ResultKey = SourceKey"`. The source key column named in an equality expression must exist in every input table.

</Param>
<Param name="inputTables" type="Table...">

The tables to join. All non-key columns from each table are added to the result.

</Param>
<Param name="columnsToMatch" type="String">

The key columns as one comma-separated string, e.g., `"Key1, Key2"`. This form is equivalent to passing the same entries in a `keys` array. Each entry can be a column name common to every input table, or an equality expression that renames the key column in the result, e.g., `"ResultKey = SourceKey"`. The source key column named in an equality expression must exist in every input table.

</Param>
<Param name="multiJoinInputs" type="MultiJoinInput...">

One or more [`MultiJoinInput`](./MultiJoinInput.md) objects. Each object specifies a table, its key columns, and, optionally, the columns to add from it. If no columns to add are specified, all non-key columns from that table are added. The resulting key column names must be the same for every [`MultiJoinInput`](./MultiJoinInput.md) in the join.

</Param>
</ParamTable>

## Returns

A [`MultiJoinTable`](./MultiJoinTable.md) object, which is not itself a table. To get the result table, call its `table` method.

## Examples

The following example creates a [`MultiJoinTable`](./MultiJoinTable.md) from three input tables using a `columnsToMatch` string. Each table holds the letter grades for one grade level, and not every student appears in every table.

```groovy test-set=1 order=grade5,grade6,grade7,result
// import multi-join classes
import io.deephaven.engine.table.MultiJoinFactory
import io.deephaven.engine.table.MultiJoinTable

// create tables
grade5 = newTable(
    stringCol("Name", "Mark", "Austin", "Sandra", "Andy", "Caleb"),
    stringCol("Grade5", "A", "A", "C", "B", "A"),
)

grade6 = newTable(
    stringCol("Name", "Sandra", "Andy", "Kathy", "June", "Caleb"),
    stringCol("Grade6", "B", "C", "D", "A", "A"),
)

grade7 = newTable(
    stringCol("Name", "Austin", "Kathy", "Sandra", "Mark", "Caleb"),
    stringCol("Grade7", "C", "B", "A", "C", "B"),
)

// create a MultiJoinTable object and join the three tables
MultiJoinTable mjTable = MultiJoinFactory.of("Name", grade5, grade6, grade7)

// get the result table
result = mjTable.table()
```

The result has one row for each student. Sandra and Caleb appear in all three tables, so their rows have no null values.

The following example matches on two key columns using a `keys` array. A row from each table contributes to the same result row only if both `Name` and `Subject` match.

```groovy order=midterm,finalExam,result
import io.deephaven.engine.table.MultiJoinFactory

midterm = newTable(
    stringCol("Name", "Andy", "Andy", "June"),
    stringCol("Subject", "Math", "Art", "Math"),
    intCol("Midterm", 88, 92, 75),
)

finalExam = newTable(
    stringCol("Name", "Andy", "June", "June"),
    stringCol("Subject", "Math", "Math", "Art"),
    intCol("Final", 91, 80, 95),
)

result = MultiJoinFactory.of(["Name", "Subject"] as String[], midterm, finalExam).table()
```

Math has scores from both tables for Andy and June. Each Art row appears in only one table, so the other score is null.

The following example uses `grade5` and `grade6` from the first example, but joins them with a third table using [`MultiJoinInput`](./MultiJoinInput.md) objects. Each [`MultiJoinInput`](./MultiJoinInput.md) sets the key columns and the added columns for its own table. The key column in `clubs` is named `Student` instead of `Name`. Only the `Club` column from `clubs` is added to the result, renamed to `SchoolClub`.

```groovy test-set=1 order=clubs,result
// import multi-join classes
import io.deephaven.engine.table.MultiJoinFactory
import io.deephaven.engine.table.MultiJoinInput

clubs = newTable(
    stringCol("Student", "Andy", "Kathy", "Mark", "June"),
    stringCol("Club", "Chess", "Drama", "Robotics", "Chess"),
    stringCol("Advisor", "Lee", "Ortiz", "Patel", "Lee"),
)

// create MultiJoinInput objects
// all non-key columns added
mj1 = MultiJoinInput.of(grade5, "Name")
mj2 = MultiJoinInput.of(grade6, "Name")
// key column mapped to Name, and one column added and renamed
mj3 = MultiJoinInput.of(clubs, "Name = Student", "SchoolClub = Club")

// create a MultiJoinTable object
mjTable = MultiJoinFactory.of(mj1, mj2, mj3)

result = mjTable.table()
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [`intCol`](../create/intCol.md)
- [`MultiJoinInput`](./MultiJoinInput.md)
- [`MultiJoinTable`](./MultiJoinTable.md)
- [`naturalJoin`](./natural-join.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`MultiJoinFactory` Javadoc](/core/javadoc/io/deephaven/engine/table/MultiJoinFactory.html)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
