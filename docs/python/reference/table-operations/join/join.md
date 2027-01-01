---
title: join
slug: ./join
---

`join` joins data from a pair of tables — a left and right table — based on a set of match columns. The match columns establish key identifiers in the left table that are used to find data in the right table.

Keys can be constructed from multiple columns. Key columns can be of any data type, but each left key column must have the same data type as its corresponding right key column. Java arrays are compared by identity, so two separate arrays with the same elements do not match.

Custom Java objects used as keys must implement consistent `equals` and `hashCode` methods. Python objects, which are stored as [PyObjects](../../../how-to-guides/pyobjects.md), match only when both rows hold the same object, even if their class defines `__eq__`. To match by value, join on a typed column, such as a string or integer column.

If either input table is [ticking](../../../conceptual/table-update-model.md), the output table updates as rows are added, removed, or modified.

With match columns, `join` is an inner join. Without them, it is a cross join. The output table follows these rules:

- Rows without a match are not included in the result.
- Null key values match each other.
- If a left table row matches multiple right table rows, the result includes every matching combination.
- If no match columns are specified, the result includes every combination of left and right table rows.

## When to use

Use `join` when a left table row can match more than one right table row and the result must include every match. The result can be much larger than either input table, especially when no match columns are specified.

- If each left table row has at most one matching right table row, prefer [`natural_join`](./natural-join.md), which is likely to perform better. Unlike `join`, [`natural_join`](./natural-join.md) by default keeps left table rows that have no match.
- To include every match and also keep left table rows that have no match, use [`left_outer_join`](./left-outer-join.md).

## Syntax

```python syntax
left.join(
    table: Table,
    on: str | Sequence[str] | None = None,
    joins: str | Sequence[str] | None = None,
    reserve_bits: int | None = None,
) -> Table
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The right table. Data from this table is added to the left table.

</Param>
<Param name="on" type="str | Sequence[str] | None" optional>

Columns from the left and right tables used to join on.

- `["A = B"]` joins when column `A` from the left table matches column `B` from the right table.
- `["X"]` joins on column `X` from both the left and right tables. This is equivalent to `["X = X"]`.
- `"X, A = B"` or `["X", "A = B"]` joins when column `X` matches from both the left and right tables, and when column `A` from the left table matches column `B` from the right table.
- If this argument is omitted or left empty, `join` performs a cross join. The result is a table with every possible combination of rows from the two tables.

</Param>
<Param name="joins" type="str | Sequence[str] | None" optional>

The columns from the right table to add to the left table:

- `None` (the default) or `[]` adds all columns from the right table to the left table, except right table columns whose names match a left table column in `on`.
- `["X"]` adds column `X` from the right table to the left table as column `X`.
- `["Y = X"]` adds column `X` from the right table to the left table and renames it to `Y`.

The operation fails if an added column has the same name as a left table column. To avoid this, rename the added column.

</Param>
<Param name="reserve_bits" type="int | None" optional>

The number of bits of each result [row key](../../../conceptual/table-update-model.md#describing-table-updates) to reserve for the matching right table row. A result row key has 63 usable bits. The high bits hold the left table row's key, and the low bits identify the matching right table row.

The value must be from 1 to 62. The default value is `None`, which uses the value of the `CrossJoinHelper.numRightBitsToReserve` [configuration property](../../../how-to-guides/configuration/configuration-properties.md). That property defaults to 10.

The setting does not change the result's data or row order. It affects how often existing rows move to new row keys and whether the keys fit in the available bits:

- If the right table is ticking and a group of matching right table rows outgrows the reserved bits, the join reserves more bits and shifts the existing result rows to new row keys. Reserving enough bits for the largest group avoids this.
- If the largest group is small, reserving fewer bits leaves more bits for the left table's row keys.
- If there are no match columns, the number of bits needed for the right table rows depends on the right table's largest row key, not its number of rows. If the right table's row keys are sparse, call [`flatten`](../select/flatten.md) on it before the join.
- The join fails with a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) caused by an [`OutOfKeySpaceException`](/core/javadoc/io/deephaven/engine/exceptions/OutOfKeySpaceException.html) if the bits needed for the left table's largest row key plus the bits used for the right table rows exceed 63. If a later update causes this, the result table reports an error and stops updating. If the left table's row keys are sparse, call [`flatten`](../select/flatten.md) on it before the join.

A join whose result can never change, such as a join of two [static tables](../../../conceptual/table-types.md#static-tables), ignores `reserve_bits` and uses just enough bits for its right table rows.

</Param>
</ParamTable>

## Returns

A new table containing every combination of matching left and right table rows. Each row has all of the left table's columns plus the columns added from the right table. Rows are in left table order. Rows that share a left table row are in right table order.

On [ticking tables](../../../conceptual/table-update-model.md), this operation causes tick expansion: a change to one input row can change several result rows.

## Examples

The following examples use two tables. The `left` table lists employees, and the `right` table lists departments.

```python test-set=1 order=left,right
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

left = new_table(
    [
        string_col(
            "LastName",
            ["Rafferty", "Jones", "Steiner", "Robins", "Smith", "Rogers", "DelaCruz"],
        ),
        int_col("DeptID", [31, 33, 33, 34, 34, 36, NULL_INT]),
        string_col(
            "Telephone",
            [
                "(303) 555-0162",
                "(303) 555-0149",
                "(303) 555-0184",
                "(303) 555-0125",
                "",
                "",
                "(303) 555-0160",
            ],
        ),
    ]
)

right = new_table(
    [
        int_col("DeptID", [31, 33, 34, 35]),
        string_col("DeptName", ["Sales", "Engineering", "Clerical", "Marketing"]),
        string_col(
            "DeptTelephone",
            ["(303) 555-0136", "(303) 555-0162", "(303) 555-0175", "(303) 555-0171"],
        ),
    ]
)
```

The following example joins the left and right tables on the `DeptID` match column.

```python test-set=1 order=result
result = left.join(table=right, on=["DeptID"])
```

The `left` table has seven rows of data and the `right` table has four rows of data, but the `result` table has five rows. This is because the last two rows of the `left` table and the last row of the `right` table have no matches in the `DeptID` column, so they are not included in the resulting table.

If a column to add from the right table has the same name as a column in the left table, the operation fails. To avoid this, give the column a new name in the `joins` argument. In the following example, both tables have a `Telephone` column, and the right table's `Telephone` column is added to the result as `DeptTelephone`. The example first uses [`rename_columns`](../select/rename-columns.md) to create the name conflict.

```python test-set=1 order=right_renamed,result
right_renamed = right.rename_columns(["Telephone = DeptTelephone"])

result = left.join(
    table=right_renamed,
    on=["DeptID"],
    joins=["DeptName", "DeptTelephone = Telephone"],
)
```

In the following example, the right table has two rows for `DeptID` 31 and a row with a null `DeptID`. The result contains every combination of matching rows, so Rafferty appears twice. Null values match each other, so DelaCruz is matched with the Safety department.

```python test-set=1 order=right_multi,result
right_multi = new_table(
    [
        int_col("DeptID", [31, 31, 33, 34, 35, NULL_INT]),
        string_col(
            "DeptName",
            ["Sales", "Support", "Engineering", "Clerical", "Marketing", "Safety"],
        ),
        string_col(
            "DeptTelephone",
            [
                "(303) 555-0136",
                "(303) 555-0187",
                "(303) 555-0162",
                "(303) 555-0175",
                "(303) 555-0171",
                "(303) 555-0145",
            ],
        ),
    ]
)

result = left.join(table=right_multi, on=["DeptID"])
```

The match columns can have different names in the left and right tables. The following example matches the left table's `DeptNumber` column to the right table's `DeptID` column. To perform this match, the `on` argument must name both columns: `"DeptNumber = DeptID"`.

```python test-set=1 order=left_renamed,result
left_renamed = left.rename_columns(["DeptNumber = DeptID"])

result = left_renamed.join(table=right, on=["DeptNumber = DeptID"], joins=["DeptName"])
```

If `on` is omitted, every left table row is combined with every right table row. With seven left rows and four right rows, the result has 28 rows. Because `joins` is also omitted, all of the right table's columns are added. This example uses `left_renamed` from the previous example because it has no column names in common with `right`, so no added column causes a name conflict.

```python test-set=1 order=result
result = left_renamed.join(table=right)
```

The following example sets `reserve_bits` for a join whose left table is a [time table](../create/timeTable.md), which adds rows over time. Two bits are enough for up to four matching right table rows per left table row. That is sufficient here because no `DeptID` has more than two rows in `right_multi`.

```python test-set=1 ticking-table order=null
from deephaven import time_table

calls = time_table("PT1s").update("DeptID = (int)(31 + ii % 5)")

result = calls.join(
    table=right_multi, on=["DeptID"], joins=["DeptName"], reserve_bits=2
)
```

Reserving two bits instead of the default 10 leaves more bits for the row keys of `calls`, which grow as the table adds rows.

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [Configuration properties](../../../how-to-guides/configuration/configuration-properties.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [Handle PyObjects in tables](../../../how-to-guides/pyobjects.md)
- [`flatten`](../select/flatten.md)
- [`int_col`](../create/intCol.md)
- [`left_outer_join`](./left-outer-join.md)
- [`natural_join`](./natural-join.md)
- [`new_table`](../create/newTable.md)
- [`rename_columns`](../select/rename-columns.md)
- [`string_col`](../create/stringCol.md)
- [`time_table`](../create/timeTable.md)
- [`update`](../select/update.md)
- [`join` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.join)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`OutOfKeySpaceException` Javadoc](/core/javadoc/io/deephaven/engine/exceptions/OutOfKeySpaceException.html)
