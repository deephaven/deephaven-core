---
title: isFlat
---

The `isFlat` method returns `true` if the table is guaranteed to be flat, and `false` otherwise.

A flat table's [row keys](../../../conceptual/table-update-model.md#describing-table-updates) run contiguously from 0 to the number of rows minus 1, and stay that way after every update. A `false` result does not mean the row keys have gaps. It means only that the engine does not guarantee flatness, so a table whose row keys happen to run from 0 can still return `false`.

Use [`flatten`](../create/flatten.md) to get a flat version of a table.

## Syntax

```groovy syntax
source.isFlat() -> boolean
```

## Parameters

This method takes no arguments.

## Returns

A boolean value that is `true` if the table is guaranteed to be flat or `false` otherwise.

## Example

The following example creates a table with [`emptyTable`](../create/emptyTable.md), filters it with [`where`](../filter/where.md), and flattens the filtered table with [`flatten`](../create/flatten.md). It also filters the source table to its first five rows. It then prints the result of `isFlat` for each table.

```groovy order=:log
source = emptyTable(10).update("X = i")
filtered = source.where("X % 2 == 0")
flat = filtered.flatten()
firstFive = source.where("X < 5")

println source.isFlat()
println filtered.isFlat()
println flat.isFlat()
println firstFive.isFlat()
```

The source table's row keys run from 0 to 9, and the flattened table's run from 0 to 4, so both print `true`. The filtered table keeps the row keys of the rows that pass the filter (0, 2, 4, 6, and 8), so it prints `false`. The `firstFive` table's row keys happen to run from 0 to 4, but [`where`](../filter/where.md) does not guarantee flatness, so it also prints `false`.

## Related documentation

- [Table update model](../../../conceptual/table-update-model.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Access table metadata](../../../how-to-guides/metadata.md)
- [`emptyTable`](../create/emptyTable.md)
- [`flatten`](../create/flatten.md)
- [`where`](../filter/where.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#isFlat())
