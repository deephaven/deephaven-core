---
title: moveColumns
---

The `moveColumns` method creates a new table with the specified columns moved to the given column index, optionally renaming them. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```groovy syntax
table.moveColumns(index, columnsToMove...)
```

## Parameters

<ParamTable>
<Param name="index" type="int">

The zero-based column index at which to place the specified columns in the new table, so index 2 is the third column. A negative index places the columns first, and an index past the last column places them last.

</Param>
<Param name="columnsToMove" type="String...">

The column(s) to move. Each entry can be a column name or a rename expression of the form `"NewColumnName = OldColumnName"`.

Renames follow the same rules as [`renameColumns`](./rename-columns.md), except that renamed columns move to `index` instead of staying in place. The method applies all renames simultaneously, so two columns can swap names. If a new name matches an existing column that `columnsToMove` does not also move (as a column name or as the source of a rename), the method drops that existing column from the result.

The method throws an `IllegalArgumentException` if a source column does not exist or if a source or destination column appears more than once.

</Param>
</ParamTable>

## Returns

A new table with the specified columns inserted at the given index, in the order they appear in `columnsToMove`. All other columns keep their original order, minus any column that a rename replaces.

## Examples

The following example moves column `C` to the second position (index 1) in the new table.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

result = source.moveColumns(1, "C")
```

The following example moves columns `C` and `D` to the second and third positions (indexes 1 and 2) in the new table.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

result = source.moveColumns(1, "C", "D")
```

The following example moves column `C` to the second position (index 1) and renames it to `Variety` in the same call.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

result = source.moveColumns(1, "Variety = C")
```

The following example moves column `D` to the first position and renames it to `B`. Because the call does not also move the existing `B` column, the result drops it.

```groovy order=source,result
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

result = source.moveColumns(0, "B = D")
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md)
- [`moveColumnsUp`](./move-columns-up.md)
- [`moveColumnsDown`](./move-columns-down.md)
- [`renameColumns`](./rename-columns.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#moveColumns(int,java.lang.String...))
