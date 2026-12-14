---
title: moveColumnsDown
---

The `moveColumnsDown` method creates a new table with the specified columns moved to the rightmost positions, in the order given. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```groovy syntax
table.moveColumnsDown(columnsToMove...)
```

## Parameters

<ParamTable>
<Param name="columnsToMove" type="String...">

Columns to move to the right side of the new table. To rename a column as it moves, use the syntax `NewColumnName = OldColumnName`. A rename follows the same rules as [`renameColumns`](./rename-columns.md): if the new name matches an existing column that `columnsToMove` does not also move, the result omits that existing column. The method applies all renames simultaneously, so two columns can swap names.

Each source column must exist, and no source or destination column can appear more than once. Otherwise, the method throws an `IllegalArgumentException`.

</Param>
</ParamTable>

## Returns

A new table with the remaining columns in their original order, minus any column that a rename replaces, followed by the specified columns in the order given.

## Examples

The following example creates a table and then:

- Moves column `B` to the last position.
- Moves columns `B` and `D` to the last two positions, in that order.
- Moves column `C` to the last position and renames it to `Variety`.
- Moves column `C` to the last position and renames it to `D`, which replaces the existing column `D`.

```groovy order=source,resultOne,resultTwo,resultRenamed,resultReplaced
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

resultOne = source.moveColumnsDown("B")
resultTwo = source.moveColumnsDown("B", "D")
resultRenamed = source.moveColumnsDown("Variety = C")
resultReplaced = source.moveColumnsDown("D = C")
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md)
- [`moveColumns`](./move-columns.md)
- [`moveColumnsUp`](./move-columns-up.md)
- [`renameColumns`](./rename-columns.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#moveColumnsDown(java.lang.String...))
