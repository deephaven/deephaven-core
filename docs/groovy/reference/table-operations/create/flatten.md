---
title: flatten
---

The `flatten` method returns a version of the source table with a flat row set. A table is flat when its row keys run contiguously from 0 to the number of rows minus 1. The result shares the source table's column data rather than copying it, and when the source table is refreshing, the result updates whenever the source does and stays flat. Each row added or removed in the middle of the table changes the row keys of every row after it.

[`isFlat`](../metadata/isFlat.md) returns `true` when the engine guarantees that a table's row set stays flat. If `isFlat` already returns `true` for the source table, `flatten` returns the source table itself.

## Syntax

```groovy syntax
table.flatten()
```

## Parameters

This method takes no arguments.

## Returns

A [`Table`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html) with a flat row set.

## Example

The following example filters an [empty table](./emptyTable.md) with [`where`](../filter/where.md). The filter keeps the rows with row keys 0, 2, 4, 6, and 8, so the filtered table's row keys are not contiguous and the table is not flat. The first `println` shows `false` for the filtered table, and the second shows `true` for the result of `flatten`. The `RowKey` column in `sourceKeys` and `resultKeys` is added with [`updateView`](../select/update-view.md) and uses the [`k`](../../query-language/variables/special-variables.md) special variable to show each row's key: 0, 2, 4, 6, and 8 before flattening, and 0 through 4 after.

```groovy order=:log,sourceKeys,resultKeys
source = emptyTable(10).update("X = i").where("X % 2 == 0")

println source.isFlat()

result = source.flatten()

println result.isFlat()

sourceKeys = source.updateView("RowKey = k")
resultKeys = result.updateView("RowKey = k")
```

## Related documentation

- [`emptyTable`](./emptyTable.md)
- [`isFlat`](../metadata/isFlat.md)
- [Special variables](../../query-language/variables/special-variables.md)
- [`updateView`](../select/update-view.md)
- [`where`](../filter/where.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/Table.html#flatten())
