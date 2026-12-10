---
title: lazyUpdate
---

The `lazyUpdate` method creates a new table that adds or replaces one column for each [formula](../../../how-to-guides/formulas.md).

`lazyUpdate` computes column [formulas](../../../how-to-guides/formulas.md) on demand. It computes nothing for a cell until that cell is read. It caches each result in memory, keyed by the formula's input values, so it computes each formula only once for each distinct set of input values.

A null result in an object column, such as a `String` column, is not cached, so the formula runs again each time those inputs are read. Null values in primitive columns, such as numeric columns, are cached like any other value.

> [!NOTE]
> `lazyUpdate`, [`updateView`](./update-view.md), and [`update`](./update.md) take the same arguments. For deterministic formulas, they also return tables with the same values.

> [!CAUTION]
> If a formula calls a non-deterministic method, such as one that returns a random number or the current time, `lazyUpdate` returns the same cached value for every row with the same input values. Use [`update`](./update.md) for such formulas instead, or [`select`](./select.md) if the result needs only the listed columns.

## When to use `lazyUpdate`

Use `lazyUpdate` when the formula inputs have few distinct values. In that case, `lazyUpdate`:

- Uses less memory than [`update`](./update.md), which stores one result for every row.
- Requires less computation than [`updateView`](./update-view.md), which runs the formula each time a cell is read.

When the inputs have many distinct values, [`update`](./update.md) uses less memory: `lazyUpdate` stores each set of inputs and its result in a map, whereas [`update`](./update.md) stores results more compactly in an array. A formula that uses the [special variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k` has a different input for every row, so [`update`](./update.md) is the better choice.

`lazyUpdate` never evicts cached values, so on a [ticking table](../../../conceptual/table-update-model.md) the cache grows with every new distinct set of input values. Its advantage over [`update`](./update.md) holds only while the number of distinct inputs stays small over the table's lifetime.

## Syntax

```groovy syntax
table.lazyUpdate(columns...)
```

## Parameters

<ParamTable>
<Param name="columns" type="String...">

[Formulas](../../../how-to-guides/formulas.md) to compute columns in the new table; e.g., `"X = A * sqrt(B)"`.

</Param>
<Param name="columns" type="Collection<? extends Selectable>">

[`Selectable`](/core/javadoc/io/deephaven/api/Selectable.html) objects that define the columns to compute in the new table; e.g., `Selectable.from("X = A * sqrt(B)")` or `[Selectable.parse("X = A * sqrt(B)")]`.

</Param>
</ParamTable>

## Returns

A new table that includes the source table's columns plus the columns the formulas define. A formula that names an existing column replaces it. As with [`update`](./update.md) and [`updateView`](./update-view.md), the new table references the source table's existing columns instead of copying them.

## Examples

The following example adds column `Y`, the square root of column `C`. Column `C` contains only the values 2 and 5, so the engine calls [`sqrt`](../../query-language/query-library/auto-imported/math.md) only twice: once for each value, the first time a consumer, such as the table display, reads a row with that value. `lazyUpdate` caches both results and reuses them for the remaining rows.

```groovy order=source,result
source = newTable(
    stringCol("A", "The", "At", "Is", "On"),
    intCol("B", 1, 2, 3, 4),
    intCol("C", 5, 2, 5, 5)
)

result = source.lazyUpdate("Y = sqrt(C)")
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Formulas](../../../how-to-guides/formulas.md)
- [Select and create columns](../../../how-to-guides/use-select-view-update.md)
- [Choose the right selection method](../../../how-to-guides/use-select-view-update.md#choose-the-right-column-selection-method)
- [Cache results with `lazyUpdate`](../../../how-to-guides/use-select-view-update.md#cache-results-with-lazyupdate)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`select`](./select.md)
- [Special variables and constants](../../query-language/variables/special-variables.md)
- [`sqrt`](../../query-language/query-library/auto-imported/math.md)
- [`stringCol`](../create/stringCol.md)
- [`update`](./update.md)
- [`updateView`](./update-view.md)
- [`Selectable` Javadoc](/core/javadoc/io/deephaven/api/Selectable.html)
- [`lazyUpdate` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#lazyUpdate(java.lang.String...))
