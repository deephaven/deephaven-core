---
title: moveColumnsUp
---

The `moveColumnsUp` method creates a new table with the specified columns moved to the leftmost positions, in the order given. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does.

## Syntax

```groovy syntax
table.moveColumnsUp(columnsToMove...)
```

## Parameters

<ParamTable>
<Param name="columnsToMove" type="String...">

Columns to move to the left side of the new table. To rename a column as it moves, use the syntax `NewColumnName = OldColumnName`. A rename follows the same rules as [`renameColumns`](./rename-columns.md): if the new name matches an existing column that `columnsToMove` does not also move, the result omits that existing column. The method applies all renames simultaneously, so two columns can swap names.

Each source column must exist, and no source or destination column can appear more than once. Otherwise, the method throws an `IllegalArgumentException`.

</Param>
</ParamTable>

## Returns

A new table with the specified columns first, in the order given, followed by the remaining columns in their original order, minus any column that a rename replaces.

## Examples

The following example creates a table and then:

- Moves column `B` to the first position.
- Moves columns `D` and `B` to the first two positions, in that order.
- Moves column `C` to the first position and renames it to `Variety`.
- Moves column `C` to the first position and renames it to `A`, which replaces the existing column `A`.

```groovy order=source,resultOne,resultTwo,resultRenamed,resultReplaced
source = newTable(
    stringCol("A", "apple", "apple", "orange", "orange", "plum", "plum"),
    intCol("B", 1, 1, 2, 2, 3, 3),
    stringCol("C", "Macoun", "Opal", "Navel", "Cara Cara", "Greengage", "Mirabelle"),
    intCol("D", 1, 2, 12, 3, 2, 3),
)

resultOne = source.moveColumnsUp("B")
resultTwo = source.moveColumnsUp("D", "B")
resultRenamed = source.moveColumnsUp("Variety = C")
resultReplaced = source.moveColumnsUp("A = C")
```

## Related documentation

- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Drop, move, and rename columns](../../../how-to-guides/drop-move-rename-columns.md)
- [`moveColumns`](./move-columns.md)
- [`moveColumnsDown`](./move-columns-down.md)
- [`renameColumns`](./rename-columns.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#moveColumnsUp(java.lang.String...))
