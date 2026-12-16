---
title: left_outer_join
---

`left_outer_join` joins data from a left table and a right table based on match columns. The `on` parameter specifies the match columns.

The result contains every row from the left table, which is the first table given. Each left table row is combined with every right table row that has equal values in the match columns. Unlike [`join`](./join.md), `left_outer_join` keeps left table rows that have no match, with null values in the columns from the right table.

If either input table is [ticking](../../../conceptual/table-update-model.md), the result updates as rows are added, removed, or modified.

Match columns can be of any data type, but each pair of matched columns must have the same data type. Null key values match each other. Java arrays are compared by identity, so two separate arrays with the same elements do not match.

Custom Java objects used as keys must implement consistent `equals` and `hashCode` methods. Python objects, which are stored as [PyObjects](../../../how-to-guides/pyobjects.md), match only when both rows hold the same object, even if their class defines `__eq__`. To match by value, join on a typed column, such as a string or integer column.

> [!NOTE]
> This table operation is experimental. The API may change in the future.

## When to use

Use `left_outer_join` when a left table row can match more than one right table row and the result must keep left table rows that have no match.

- If each left table row has at most one matching right table row, prefer [`natural_join`](./natural-join.md), which also keeps left table rows that have no match by default and is likely to perform better.
- To also keep right table rows that have no match, use [`full_outer_join`](./full-outer-join.md).

## Syntax

`left_outer_join` is a function in the `deephaven.experimental.outer_joins` module that takes both tables as arguments.

```python syntax
left_outer_join(
    l_table: Table,
    r_table: Table,
    on: str | Sequence[str] | None = None,
    joins: str | Sequence[str] | None = None,
    reserve_bits: int | None = None,
) -> Table
```

## Parameters

<ParamTable>
<Param name="l_table" type="Table">

The left table from which data is joined.

</Param>
<Param name="r_table" type="Table">

The right table from which data is joined.

</Param>
<Param name="on" type="str | Sequence[str] | None" optional>

Columns from the left and right tables used to join on. The default value is `None`.

- `"A = B"` joins when column `A` from the left table matches column `B` from the right table.
- `"X"` joins on column `X` from both the left and right tables. Equivalent to `"X = X"`.
- `"X, A = B"` or `["X", "A = B"]` joins when column `X` matches from both the left and right tables, and when column `A` from the left table matches column `B` from the right table.
- `None` or an empty sequence specifies no match columns, so every left table row is combined with every right table row.

</Param>
<Param name="joins" type="str | Sequence[str] | None" optional>

The columns from the right table to add to the left table. The default value is `None`.

- `None` or an empty sequence adds all columns from the right table to the left table, except right table columns whose names match a left table column in `on`.
- `"X"` adds column `X` from the right table to the left table as column `X`.
- `"Y = X"` adds column `X` from the right table to the left table and renames it to `Y`.
- `"X, Y = Z"` or `["X", "Y = Z"]` adds columns `X` and `Z` from the right table to the left table and renames `Z` to `Y`.

An error occurs if an added column has the same name as a left table column. Rename the column to avoid the conflict.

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

A new table containing all rows from the left table and matching rows from the right table. Each row has all of the left table's columns plus the columns added from the right table. If a left table row matches several right table rows, the result includes every matching combination. A left table row with no matching right table rows is included once, with null values in the columns from the right table. Rows are in left table order. Rows that share a left table row are in right table order.

If no match columns are specified, every combination of left and right table rows is included. If the right table is empty, each left table row is still included once, with null values in the columns from the right table.

On [ticking tables](../../../conceptual/table-update-model.md), this operation causes tick expansion: a change to one input row can change several result rows.

## Examples

The following example creates two source tables and performs a `left_outer_join` on them. It omits the `joins` argument, so all columns from the `right` table except the match column `I` are added to `result`.

```python order=left,right,result
from deephaven.experimental.outer_joins import left_outer_join
from deephaven import empty_table

left = empty_table(10).update(["I = ii % 5 + 1", "A = `left` + ii"])
right = empty_table(10).update(["I = ii % 3", "B = `right` + ii", "C = Math.sin(I)"])

result = left_outer_join(l_table=left, r_table=right, on=["I"])
```

Each `left` row where `I` is 1 or 2 matches three `right` rows, so it appears three times in `result`. The `left` rows where `I` is 3, 4, or 5 have no match, so they appear once, with null values in `B` and `C`. The `right` rows where `I` is 0 match no `left` row and do not appear.

The following example creates two source tables and performs a `left_outer_join` on them. It specifies `C` as the only `joins` column, so `C` is the only column from the `right` table that is added to `result`.

```python order=left,right,result
from deephaven.experimental.outer_joins import left_outer_join
from deephaven import empty_table

left = empty_table(10).update(["I = ii % 5 + 1", "A = `left` + ii"])
right = empty_table(10).update(["I = ii % 3", "B = `right` + ii", "C = Math.sin(I)"])

result = left_outer_join(l_table=left, r_table=right, on=["I"], joins=["C"])
```

The example below shows how to [join tables on match columns with different names](../../../how-to-guides/joins-exact-relational.md#match-columns-with-different-names) and [rename joined columns](../../../how-to-guides/joins-exact-relational.md#rename-joined-columns) when performing a `left_outer_join`. Both tables have a column named `Y`, so adding `Y` from the `right` table without renaming it would cause a name conflict.

```python order=left,right,result
from deephaven.experimental.outer_joins import left_outer_join
from deephaven import empty_table

left = empty_table(10).update(["X1 = ii % 5 + 1", "Y = Math.sin(X1)"])
right = empty_table(10).update(["X2 = ii % 3", "Y = Math.cos(X2)"])

result = left_outer_join(l_table=left, r_table=right, on=["X1 = X2"], joins=["Z = Y"])
```

The result does not include `X2`, because `joins` lists only `Y`. Where `X1` is 3, 4, or 5, no `right` row matches, so `Z` is null.

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Table types](../../../conceptual/table-types.md)
- [Choose a join method](../../../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Configuration properties](../../../how-to-guides/configuration/configuration-properties.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [Handle PyObjects in tables](../../../how-to-guides/pyobjects.md)
- [`empty_table`](../create/emptyTable.md)
- [`flatten`](../select/flatten.md)
- [`full_outer_join`](./full-outer-join.md)
- [`join`](./join.md)
- [`natural_join`](./natural-join.md)
- [`update`](../select/update.md)
- [`left_outer_join` Pydoc](/core/pydoc/code/deephaven.experimental.outer_joins.html#deephaven.experimental.outer_joins.left_outer_join)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`OutOfKeySpaceException` Javadoc](/core/javadoc/io/deephaven/engine/exceptions/OutOfKeySpaceException.html)
