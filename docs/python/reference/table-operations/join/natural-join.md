---
title: natural_join
---

`natural_join` joins data from a pair of tables — a left and right table — based upon match columns. The match columns establish key identifiers in the left table that are used to find data in the right table.

Match columns can be of any data type. Null key values match each other.

Keys that are objects are compared as follows:

- **Java objects**, such as strings and `BigDecimal` values, match when Java's `equals` method returns true. For example, the `BigDecimal` values `1.0` and `1.00` do not match, because `equals` compares their scale.
- **Custom Java objects** must implement consistent `equals` and `hashCode` methods.
- **Python objects**, which are stored as [PyObjects](../../../how-to-guides/pyobjects.md), match only when both rows hold the same object, even if their class defines `__eq__`. To match by value, join on a typed column, such as a string or integer column.

The output table contains all of the rows and columns of the left table plus additional columns containing data from the right table. By default:

- If a left table row has no match in the right table, the added columns contain null values for that row.
- If a left table row matches more than one right table row, the operation fails.
- If a later update gives a left table row more than one match, the result table reports an error and stops updating.

If either input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

Use the `type` parameter to change how missing and duplicate matches are handled.

## When to use

Use `natural_join` when each left table row needs data from at most one right table row.

- To include every matching right table row, use [`join`](./join.md). It drops left table rows that have no match.
- To require exactly one match for every left table row, use [`exact_join`](./exact-join.md).

## Syntax

```python syntax
left.natural_join(
    table: Table,
    on: str | Sequence[str],
    joins: str | Sequence[str] | None = None,
    type: NaturalJoinType = NaturalJoinType.ERROR_ON_DUPLICATE
) -> Table
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The right table. Data from this table is added to the left table.

</Param>
<Param name="on" type="str | Sequence[str]">

Columns from the left and right tables used to join on. Each pair of matched columns must have the same data type.

- `["A = B"]` joins when column `A` from the left table matches column `B` from the right table.
- `["X"]` joins on column `X` from both the left and right tables. Equivalent to `["X = X"]`.
- `["X", "A = B"]` joins when column `X` matches from both the left and right tables, and when column `A` from the left table matches column `B` from the right table.
- `[]` treats every right table row as a match for every left table row. If the right table has more than one row, set `type` to `FIRST_MATCH` or `LAST_MATCH`.

</Param>
<Param name="joins" type="str | Sequence[str] | None" optional>

The columns from the right table to add to the left table:

- `None` (default) or `[]` adds all columns from the right table to the left table, except right table columns whose names match a left table column in `on`.
- `["X"]` adds column `X` from the right table to the left table as column `X`.
- `["Y = X"]` adds column `X` from the right table to the left table and renames it to `Y`.

An added column cannot have the same name as a left table column. To avoid a conflict, rename the added column with `["Y = X"]`.

</Param>
<Param name="type" type="NaturalJoinType" optional>

How to handle duplicate and missing keys in the right table. The default is `ERROR_ON_DUPLICATE`.

The following [`NaturalJoinType`](/core/pydoc/code/deephaven.table.html#deephaven.table.NaturalJoinType) options are available:

- `ERROR_ON_DUPLICATE`: Throw an error if a left table row matches more than one right table row. Duplicate right table keys that match no left table row do not cause an error.
- `FIRST_MATCH`: Match the first right table row and ignore later duplicates.
- `LAST_MATCH`: Match the last right table row and ignore earlier duplicates.
- `EXACTLY_ONE_MATCH`: Match exactly one right table row. Throw an error if a left table row has no match or more than one match. This is equivalent to [`exact_join`](./exact-join.md).

For most right tables, `FIRST_MATCH` and `LAST_MATCH` are equivalent to calling [`first_by`](../group-and-aggregate/firstBy.md) or [`last_by`](../group-and-aggregate/lastBy.md) on the right table's key columns before joining.

The exception is a right table that is a [blink table](../../../conceptual/table-types.md#specialization-3-blink):

- `natural_join` matches only the rows from the current update cycle.
- [`first_by`](../group-and-aggregate/firstBy.md) and [`last_by`](../group-and-aggregate/lastBy.md) cover [all rows seen since the aggregation started](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables).

To keep matches across cycles, call [`first_by`](../group-and-aggregate/firstBy.md) or [`last_by`](../group-and-aggregate/lastBy.md) on the right table's key columns before joining.

</Param>
</ParamTable>

## Returns

A new table containing all of the rows and columns of the left table, plus additional columns containing data from the right table. In each row, the added columns contain the values from the matching right table row. The `type` parameter controls what happens when a left table row has no match or more than one match.

## Examples

The following example joins the left and right tables on the match column `DeptID`. The `DeptID` values for Rogers and DelaCruz have no match in the right table, so the added columns contain null values in those rows.

```python order=left,right,result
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

result = left.natural_join(table=right, on=["DeptID"])
```

If a column added from the right table has the same name as a left table column, the join fails with a name conflict. To avoid the conflict, give the column a new name in the `joins` argument. The following example renames the right table's `Telephone` column to `DeptTelephone`.

```python order=left,right,result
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
            "Telephone",
            ["(303) 555-0136", "(303) 555-0162", "(303) 555-0175", "(303) 555-0171"],
        ),
    ]
)

result = left.natural_join(
    table=right, on=["DeptID"], joins=["DeptName", "DeptTelephone = Telephone"]
)
```

In some cases, the match columns have different names in the left and right tables. In the following example, the `DeptNumber` column in the left table corresponds to the `DeptID` column in the right table. To match them, the `on` argument names both columns, with the left table's column first: `"DeptNumber = DeptID"`.

```python order=left,right,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

left = new_table(
    [
        string_col(
            "LastName",
            ["Rafferty", "Jones", "Steiner", "Robins", "Smith", "Rogers", "DelaCruz"],
        ),
        int_col("DeptNumber", [31, 33, 33, 34, 34, 36, NULL_INT]),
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
            "Telephone",
            ["(303) 555-0136", "(303) 555-0162", "(303) 555-0175", "(303) 555-0171"],
        ),
    ]
)

result = left.natural_join(
    table=right,
    on=["DeptNumber = DeptID"],
    joins=["DeptName", "DeptTelephone = Telephone"],
)
```

To handle duplicate right table rows, specify the `type` parameter. In the following example, each key appears twice in the right table. `FIRST_MATCH` matches the first right table row for each key, and `LAST_MATCH` matches the last.

```python order=left,right,result_first,result_last
from deephaven import empty_table
from deephaven.table import NaturalJoinType

left = empty_table(5).update(["LeftKey = ii % 5", "LeftIndex = ii"])
right = empty_table(10).update(["RightKey = ii % 5", "RightIndex = ii"])

result_first = left.natural_join(
    table=right, on=["LeftKey = RightKey"], type=NaturalJoinType.FIRST_MATCH
)
result_last = left.natural_join(
    table=right, on=["LeftKey = RightKey"], type=NaturalJoinType.LAST_MATCH
)
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [Handle PyObjects in tables](../../../how-to-guides/pyobjects.md)
- [`empty_table`](../create/emptyTable.md)
- [`exact_join`](./exact-join.md)
- [`first_by`](../group-and-aggregate/firstBy.md)
- [`int_col`](../create/intCol.md)
- [`join`](./join.md)
- [`last_by`](../group-and-aggregate/lastBy.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`update`](../select/update.md)
- [`natural_join` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.natural_join)
- [`NaturalJoinType` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.NaturalJoinType)
