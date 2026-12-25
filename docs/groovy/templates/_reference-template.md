---
title: method
---

`method` does this. Returns this.

## Syntax

<!-- all the primary options -->

## Parameters

<ParamTable>
<Param name="rightTable" type="Table">

The right table. Data from this table is added to the left table.

</Param>
<Param name="columnsToMatch" type="String">

<!-- ... for multiple types, e.g., String... -->
<!-- [] for an array of values, e.g., String[] -->

The match conditions, as a comma-separated string.

- `"X"` joins on exact or inexact matches between column `X` in both tables. Equivalent to `"X >= X"`.
- `"A >= B"` joins on exact or inexact matches between column `A` in the left table and column `B` in the right table.
- `"A > B"` joins only on inexact matches between column `A` in the left table and column `B` in the right table.
- `"X = Y, A >= B"` joins on exact matches between `X` and `Y`, and on exact or inexact matches between `A` and `B`.

The last match column is the inexact match, and it cannot use `=`. Every other match column must match exactly.

</Param>
<Param name="columnsToAdd" type="String" optional>

<!-- note optional marker above -->

The columns from the right table to add to the left table:

- Omitting this argument, or passing an empty string (`""`), adds all columns from the right table, except those with the same name as a left table match column.
- `"X"` adds column `X` from the right table to the left table.
- `"Y = X"` adds column `X` from the right table to the left table and renames it `Y`.

</Param>
</ParamTable>

## Returns

A new table containing all of the rows and columns of the left table, plus additional columns containing data from the right table. For each left table row, the appended values come from the right table row whose last match column is closest to the left table value without going over, among the rows whose other match columns are equal. If no right table row matches, the appended values are null.

## Examples

<!-- Examples must be self-contained, using newTable or emptyTable. In other words, users do not have to do any special steps for them to run.

One example per syntax option.

Use the variables `source` and `result` for table names. Use camelCase when applicable.
 -->

The following example...

```groovy skip-test
```

<!-- example of an image path -->

![img](../../../assets/reference/join/aj4.png)

## Related documentation

<!-- include related how-tos, concept guides, reference articles, and Javadoc / Pydoc (in that order) -->

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Choose a join method](../how-to-guides/joins-exact-relational.md#which-method-should-you-use)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Time series and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [Exact Join](./exact-join.md)
- [Join](./join.md)
- [Left Join](./left-join.md)
- [Natural Join](./natural-join.md)
- [Reverse As-of Join](./raj.md)
- [Javadoc](/core/javadoc/)
- [Pydoc](/core/pydoc/)
