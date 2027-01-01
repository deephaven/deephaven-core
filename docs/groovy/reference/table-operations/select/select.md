---
title: select
slug: ./select
---

The `select` method creates a new [in-memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand) table that includes one column for each argument. Any columns not specified in the arguments do not appear in the resulting table.

`select` evaluates the requested columns and [stores them in memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand). It usually reuses columns that are already in memory. It copies vector columns, such as those that [`groupBy`](../group-and-aggregate/groupBy.md) creates. When a static table is sparse, such as after a filter that keeps few rows, it copies the remaining rows into compact storage.

> [!NOTE]
> `select` and [`view`](./view.md) take the same arguments: [formula strings](../../../how-to-guides/formulas.md) or a collection of [`Selectable`](../../query-language/types/Selectable.md) objects. Both methods return a table with one column for each argument. `select` stores those columns [in memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand), while [`view`](./view.md) stores formulas and recalculates cells on access.
>
> `select` fits best when some or all of these conditions apply:
>
> 1. The formula is expensive to evaluate.
> 2. Cells are accessed many times.
> 3. A large amount of memory is available.
>
> [`view`](./view.md), [`updateView`](./update-view.md), [`update`](./update.md), and [`lazyUpdate`](./lazy-update.md) differ from `select` in memory and computation costs.

## Syntax

```
table.select()
table.select(columns...)
table.select(columns)
```

## Parameters

<ParamTable>
<Param name="columns" type="String...">

Formulas to compute columns in the new table:

- Column from `table`: `"A"` (equivalent to `"A = A"`)
- Renamed column from `table`: `"X = A"`
- Calculated column: `"X = A * sqrt(B)"`

</Param>
<Param name="columns" type="Collection<? extends Selectable>">

One [`Selectable`](../../query-language/types/Selectable.md) for each column to compute in the new table. A [`Selectable`](../../query-language/types/Selectable.md) pairs a formula with [concurrency controls](../../query-language/types/ConcurrencyControl.md) such as [`withSerial`](../../query-language/types/Selectable.md#withserial).

</Param>
</ParamTable>

## Returns

A new [in-memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand) table that includes one column for each argument. If no arguments are provided, the result has one column for each column of the source table.

## Examples

In the following example, `select` has zero arguments, so all columns are selected. The source columns are already [in memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand), so `select` reuses them. If the source had formula columns, Deephaven would evaluate and store them.

```groovy order=source,result
source = newTable(
    stringCol("A", "The", "At", "Is", "On"),
    intCol("B", 1, 2, 3, 4),
    intCol("C", 5, 6, 7, 8)
)

result = source.select()
```

In the following example, column `B` is selected for the new table.

```groovy order=source,result
source = newTable(
    stringCol("A", "The", "At", "Is", "On"),
    intCol("B", 1, 2, 3, 4),
    intCol("C", 5, 6, 7, 8)
)

result = source.select("B")
```

In the following example, the new table contains source column `A` (renamed as `X`), and column `B`.

```groovy order=source,result
source = newTable(
    stringCol("A", "The", "At", "Is", "On"),
    intCol("B", 1, 2, 3, 4),
    intCol("C", 5, 6, 7, 8)
)

result = source.select("X = A", "B")
```

In the following example, Deephaven evaluates the mathematical operations and stores the results [in memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand) for the new table.

```groovy order=source,result
source = newTable(
    stringCol("A", "The", "At", "Is", "On"),
    intCol("B", 1, 2, 3, 4),
    intCol("C", 5, 6, 7, 8)
)

result = source.select("A", "X = B", "Y = sqrt(C)")
```

In the following example, a [`Selectable`](../../query-language/types/Selectable.md) marks the calculation of column `X` serial, so Deephaven evaluates its rows one at a time in [row set order](../../query-language/types/ConcurrencyControl.md). [On a ticking table](../../query-language/types/ConcurrencyControl.md#withserial), each update processes modified rows before added rows.

```groovy order=source,result
import io.deephaven.api.Selectable

source = newTable(
    intCol("B", 1, 2, 3, 4)
)

result = source.select([Selectable.parse("X = B * 2").withSerial()])
```

## Related documentation

- [`groupBy`](../group-and-aggregate/groupBy.md)
- [Choose the right selection method for your query](../../../how-to-guides/use-select-view-update.md#choose-the-right-column-selection-method)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Formulas](../../../how-to-guides/formulas.md)
- [Select and create columns](../../../how-to-guides/use-select-view-update.md)
- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Selectable](../../query-language/types/Selectable.md)
- [`withSerial`](../../query-language/types/Selectable.md#withserial)
- [ConcurrencyControl](../../query-language/types/ConcurrencyControl.md)
- [view](./view.md)
- [updateView](./update-view.md)
- [update](./update.md)
- [lazyUpdate](./lazy-update.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/TableOperations.html#select(java.lang.String...))
