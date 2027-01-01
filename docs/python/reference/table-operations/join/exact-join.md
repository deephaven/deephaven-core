---
title: exact_join
---

`exact_join` joins data from a pair of tables — a left and right table — based on a set of match columns (`on`). The values in the match columns form a key, which is used to find the matching row in the right table. A key can consist of multiple match columns.

Match columns can be of any data type, but each left match column must have the same data type as its corresponding right match column. Null key values match each other.

Custom Java objects used as keys must implement consistent `equals` and `hashCode` methods. Python objects, which are stored as [PyObjects](../../../how-to-guides/pyobjects.md), match only when both rows hold the same object, even if their class defines `__eq__`. To match by value, join on a typed column, such as a string or integer column.

Every row in the left table must match exactly one row in the right table:

- If any left row has no match or more than one match, the operation fails.
- If a later update to either table leaves a left row without exactly one match, the result table reports an error and stops updating.

Right table rows that match no left row are ignored.

If either input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

## When to use

Use `exact_join` when every left table row must have exactly one matching right table row and any other result is an error.

- To keep left table rows that have no match, use [`natural_join`](./natural-join.md). By default, it fills the added columns with null values for those rows.
- To accept more than one match, use [`natural_join`](./natural-join.md) with `type` set to `FIRST_MATCH` or `LAST_MATCH`, or use [`join`](./join.md) to include every matching row.

## Syntax

```python syntax
left.exact_join(
    table: Table,
    on: str | Sequence[str],
    joins: str | Sequence[str] | None = None
) -> Table
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The right table. Data from this table is added to the left table.

</Param>
<Param name="on" type="str | Sequence[str]">

Columns from the left and right tables used to join on.

- `["A = B"]` joins when column `A` from the left table matches column `B` from the right table.
- `["X"]` joins on column `X` from both the left and right tables. Equivalent to `["X = X"]`.
- `["X", "A = B"]` joins when column `X` matches from both the left and right tables, and when column `A` from the left table matches column `B` from the right table.
- `[]` matches every left table row to the right table's single row. The operation fails if the right table does not have exactly one row, unless the left table is empty.

</Param>
<Param name="joins" type="str | Sequence[str] | None" optional>

The columns from the right table to add to the left table:

- `None` (the default) or `[]` adds all columns from the right table, except those whose names match a left table column in `on`. A right table match column with a different name, such as `DeptID` in `["DeptNumber = DeptID"]`, is added.
- `["X"]` adds column `X` from the right table to the left table as column `X`.
- `["Y = X"]` adds column `X` from the right table to the left table and renames it to `Y`.

An added column cannot have the same name as a left table column. To avoid a conflict, rename the added column with `["Y = X"]`.

</Param>
</ParamTable>

## Returns

A new table containing all of the rows and columns of the left table plus additional columns containing data from the right table. In each row, the added columns contain the values from the matching right table row.

## Examples

The following example joins the left and right tables on the match column `DeptID`.

```python test-set=1 order=left,right,result
from deephaven import new_table
from deephaven.column import string_col, int_col

left = new_table(
    [
        string_col("LastName", ["Rafferty", "Jones", "Steiner", "Robins", "Smith"]),
        int_col("DeptID", [31, 33, 33, 34, 34]),
        string_col(
            "Telephone",
            [
                "(303) 555-0162",
                "(303) 555-0149",
                "(303) 555-0184",
                "(303) 555-0125",
                "",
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

result = left.exact_join(table=right, on=["DeptID"])
```

The right table's row for `DeptID` 35 matches no left row, so it does not appear in the result. If the left table had a row with a `DeptID` that is not in the right table, such as 36, the operation would fail.

In the following example, both tables have a `Telephone` column, so adding the right table's column under its own name would fail. The `joins` argument adds it to the result as `DeptTelephone` instead. The example first uses [`rename_columns`](../select/rename-columns.md) to create the name conflict.

```python test-set=1 order=right_renamed,result
right_renamed = right.rename_columns(["Telephone = DeptTelephone"])

result = left.exact_join(
    table=right_renamed,
    on=["DeptID"],
    joins=["DeptName", "DeptTelephone = Telephone"],
)
```

The match columns can have different names in the left and right tables. The following example matches the left table's `DeptNumber` column to the right table's `DeptID` column. To perform this match, the `on` argument must name both columns: `"DeptNumber = DeptID"`.

```python test-set=1 order=left_renamed,result
left_renamed = left.rename_columns(["DeptNumber = DeptID"])

result = left_renamed.exact_join(
    table=right, on=["DeptNumber = DeptID"], joins=["DeptName"]
)
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [Handle PyObjects in tables](../../../how-to-guides/pyobjects.md)
- [`int_col`](../create/intCol.md)
- [`join`](./join.md)
- [`natural_join`](./natural-join.md)
- [`new_table`](../create/newTable.md)
- [`rename_columns`](../select/rename-columns.md)
- [`string_col`](../create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.exact_join)
