---
title: multi_join
---

The `multi_join` function creates a [`MultiJoinTable`](#multijointable) object by performing a multi-table [natural join](./natural-join.md) on the input tables. The result has one row for each distinct key found in any input table, with the columns from every input table added to that row. Missing and duplicate keys are handled as follows:

- If an input table has no matching row for a key, the columns from that table are null in the result.
- If an input table has more than one row for a key, the operation fails.
- If a later update gives an input table more than one row for a key, the result table reports an error and stops updating.

If any input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

Key columns and added columns must meet these requirements:

- Each key column must have the same data type in every input table. Null key values match each other.
- Each column added to the result must have a unique name that differs from the names of the result's key columns.

Custom Java objects used as keys must implement consistent `equals` and `hashCode` methods. Python objects, which are stored as [PyObjects](../../../how-to-guides/pyobjects.md), match only when they are the same object, even if their class defines `__eq__`. Equal keys that are different objects produce separate result rows. To match by value, join on a typed column, such as a string or integer column.

Use [`MultiJoinInput`](#multijoininput) objects when the key columns have different names in different tables, or to rename or leave out non-key columns.

## When to use

Use `multi_join` to combine tables when no single table contains every key. A chain of [`natural_join`](./natural-join.md) calls keeps only the keys in the first table.

## Syntax

`multi_join` is a function in the `deephaven.table` module that takes the tables as arguments. It is not a method of the [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) class.

```python syntax
multi_join(
  input: Table | Sequence[Table] | MultiJoinInput | Sequence[MultiJoinInput],
  on: str | Sequence[str] | None = None,
) -> MultiJoinTable
```

## Parameters

<ParamTable>
<Param name="input" type="Table | Sequence[Table] | MultiJoinInput | Sequence[MultiJoinInput]">

The tables to join, or [`MultiJoinInput`](#multijoininput) objects specifying tables and columns to join. When `input` contains tables, all non-key columns from each table are added to the result.

</Param>
<Param name="on" type="str | Sequence[str] | None" optional>

The key column(s) to match. Each entry can be a column name common to every input table, or an equality expression that renames the key column in the result, e.g., `"ResultKey = SourceKey"`. The source key column named in an equality expression must exist in every input table.

This parameter is required when `input` contains tables. Omit it when `input` contains [`MultiJoinInput`](#multijoininput) objects.

</Param>
</ParamTable>

## Returns

A [`MultiJoinTable`](#multijointable) object, which is not itself a table. To get the result table, use its `table` property.

## Objects

### `MultiJoinTable`

A [`MultiJoinTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.MultiJoinTable) object contains the result of a `multi_join` operation. To get the result table, use the `table` property.

```python syntax
MultiJoinTable.table -> Table
```

### `MultiJoinInput`

A [`MultiJoinInput`](/core/pydoc/code/deephaven.table.html#deephaven.table.MultiJoinInput) is an object that represents an input table, its key columns, and additional columns to be used in a `multi_join` operation.

```python syntax
MultiJoinInput(
  table: Table,
  on: str | Sequence[str],
  joins: str | Sequence[str] | None = None,
) -> MultiJoinInput
```

#### `MultiJoinInput` parameters

<ParamTable>
<Param name="table" type="Table">

The table to include in the join.

</Param>
<Param name="on" type="str | Sequence[str]">

The key column(s) in this table. Each entry can be a column name, or an equality expression that maps this table's key column to the key column name in the result, e.g., `"ResultKey = SourceKey"`. The resulting key column names must be the same for every `MultiJoinInput` in the join.

</Param>
<Param name="joins" type="str | Sequence[str] | None" optional>

The column(s) to be added from this table to the result table. Each entry can be a column name or a renaming expression, e.g., `"NewColumn = OldColumn"`. If omitted, all non-key columns are added.

</Param>
</ParamTable>

## Examples

The following example uses `multi_join` with tables and a column name as inputs. Each table holds the letter grades for one grade level, and not every student appears in every table.

```python test-set=1 order=grade5,grade6,grade7,result
from deephaven.table import multi_join

from deephaven import new_table
from deephaven.column import string_col

# Create some tables
grade5 = new_table(
    [
        string_col("Name", ["Mark", "Austin", "Sandra", "Andy", "Caleb"]),
        string_col("Grade5", ["A", "A", "C", "B", "A"]),
    ]
)
grade6 = new_table(
    [
        string_col("Name", ["Sandra", "Andy", "Kathy", "June", "Caleb"]),
        string_col("Grade6", ["B", "C", "D", "A", "A"]),
    ]
)
grade7 = new_table(
    [
        string_col("Name", ["Austin", "Kathy", "Sandra", "Mark", "Caleb"]),
        string_col("Grade7", ["C", "B", "A", "C", "B"]),
    ]
)

# Join using tables and a column name
# All columns from grade5, grade6, and grade7 are included in the output
multijoin_table_simple = multi_join(input=[grade5, grade6, grade7], on="Name")

result = multijoin_table_simple.table
```

The result has one row for each student. Sandra and Caleb appear in all three tables, so their rows have no null values.

The following example matches on two key columns. A row from each table contributes to the same result row only if both `Name` and `Subject` match.

```python order=midterm,final_exam,result
from deephaven.table import multi_join

from deephaven import new_table
from deephaven.column import int_col, string_col

midterm = new_table(
    [
        string_col("Name", ["Andy", "Andy", "June"]),
        string_col("Subject", ["Math", "Art", "Math"]),
        int_col("Midterm", [88, 92, 75]),
    ]
)
final_exam = new_table(
    [
        string_col("Name", ["Andy", "June", "June"]),
        string_col("Subject", ["Math", "Math", "Art"]),
        int_col("Final", [91, 80, 95]),
    ]
)

result = multi_join(input=[midterm, final_exam], on=["Name", "Subject"]).table
```

Math has scores from both tables for Andy and June. Each Art row appears in only one table, so the other score is null.

The following example uses `grade5` and `grade6` from the first example, but joins them with a third table using [`MultiJoinInput`](#multijoininput) objects. Each [`MultiJoinInput`](#multijoininput) sets the key columns and the added columns for its own table. The key column in `clubs` is named `Student` instead of `Name`. Only the `Club` column from `clubs` is added to the result, renamed to `SchoolClub`.

```python test-set=1 order=clubs,result
from deephaven.table import MultiJoinInput, multi_join

from deephaven import new_table
from deephaven.column import string_col

clubs = new_table(
    [
        string_col("Student", ["Andy", "Kathy", "Mark", "June"]),
        string_col("Club", ["Chess", "Drama", "Robotics", "Chess"]),
        string_col("Advisor", ["Lee", "Ortiz", "Patel", "Lee"]),
    ]
)

# Join using MultiJoinInput objects
mj_input = [
    # All non-key columns added
    MultiJoinInput(table=grade5, on="Name"),
    MultiJoinInput(table=grade6, on="Name"),
    # Key column mapped to Name, and one column added and renamed
    MultiJoinInput(table=clubs, on="Name = Student", joins="SchoolClub = Club"),
]

multijoin_table_complex = multi_join(input=mj_input)

result = multijoin_table_complex.table
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Handle PyObjects in tables](../../../how-to-guides/pyobjects.md)
- [`int_col`](../create/intCol.md)
- [`natural_join`](./natural-join.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`multi_join` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.multi_join)
- [`MultiJoinInput` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.MultiJoinInput)
- [`MultiJoinTable` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.MultiJoinTable)
- [`Table` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table)
