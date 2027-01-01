---
title: select
slug: ./select
---

The `select` method creates a new [in-memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand) table that includes one column for each argument. Any columns not specified in the arguments do not appear in the resulting table.

`select` evaluates the requested columns and [stores them in memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand). It usually reuses columns that are already in memory. It copies vector columns, such as those that [`group_by`](../group-and-aggregate/groupBy.md) creates. When a static table is sparse, such as after a filter that keeps few rows, it copies the remaining rows into compact storage.

> [!NOTE]
> `select` accepts [formula strings](../../../how-to-guides/formulas.md) and [`Selectable`](../../query-language/types/Selectable.md) objects. [`view`](./view.md) accepts only [formula strings](../../../how-to-guides/formulas.md). Both methods return a table with one column for each argument. `select` stores those columns [in memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand), while [`view`](./view.md) stores formulas and recalculates cells on access.
>
> `select` fits best when some or all of these conditions apply:
>
> 1. The formula is expensive to evaluate.
> 2. Cells are accessed many times.
> 3. A large amount of memory is available.
>
> [`view`](./view.md), [`update_view`](./update-view.md), [`update`](./update.md), and [`lazy_update`](./lazy-update.md) differ from `select` in memory and computation costs.

## Syntax

```
select(formulas: str | Sequence[str] | Selectable | Sequence[Selectable] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="formulas" type="str | Sequence[str] | Selectable | Sequence[Selectable] | None" optional>

Formulas to compute columns in the new table:

- `None` or an empty sequence: returns all columns
- Column from the source table: `"A"` (equivalent to `"A = A"`)
- Renamed column from the source table: `"X = A"`
- Calculated column: `"X = A * sqrt(B)"`
- A [`Selectable`](../../query-language/types/Selectable.md): a formula plus [concurrency controls](../../query-language/types/ConcurrencyControl.md) such as [`with_serial`](../../query-language/types/Selectable.md#with_serial)

</Param>
</ParamTable>

## Returns

A new [in-memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand) table that includes one column for each argument. If no arguments are provided, the result has one column for each column of the source table.

## Examples

In the following example, `select` has zero arguments, so all columns are selected. The source columns are already [in memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand), so `select` reuses them. If the source had formula columns, Deephaven would evaluate and store them.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["The", "At", "Is", "On"]),
        int_col("B", [1, 2, 3, 4]),
        int_col("C", [5, 6, 7, 8]),
    ]
)

result = source.select()
```

In the following example, column `B` is selected for the new table.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["The", "At", "Is", "On"]),
        int_col("B", [1, 2, 3, 4]),
        int_col("C", [5, 6, 7, 8]),
    ]
)

result = source.select(formulas=["B"])
```

In the following example, the new table contains source column `A` (renamed as `X`), and column `B`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["The", "At", "Is", "On"]),
        int_col("B", [1, 2, 3, 4]),
        int_col("C", [5, 6, 7, 8]),
    ]
)

result = source.select(formulas=["X = A", "B"])
```

In the following example, Deephaven evaluates the mathematical operations and stores the results [in memory](../../../how-to-guides/use-select-view-update.md#store-new-columns-in-memory-or-calculate-them-on-demand) for the new table.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["The", "At", "Is", "On"]),
        int_col("B", [1, 2, 3, 4]),
        int_col("C", [5, 6, 7, 8]),
    ]
)

result = source.select(formulas=["A", "X = B", "Y = sqrt(C)"])
```

In the following example, a [`Selectable`](../../query-language/types/Selectable.md) marks the calculation of column `X` serial, so Deephaven evaluates its rows one at a time in [row set order](../../query-language/types/ConcurrencyControl.md). [On a ticking table](../../query-language/types/ConcurrencyControl.md#with_serial), each update processes modified rows before added rows.

```python order=source,result
from deephaven import new_table
from deephaven.column import int_col
from deephaven.table import Selectable

source = new_table([int_col("B", [1, 2, 3, 4])])

result = source.select(Selectable.parse("X = B * 2").with_serial())
```

## Related documentation

- [`group_by`](../group-and-aggregate/groupBy.md)
- [Choose the right selection method for your query](../../../how-to-guides/use-select-view-update.md#choose-the-right-column-selection-method)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Formulas](../../../how-to-guides/formulas.md)
- [Select and create columns](../../../how-to-guides/use-select-view-update.md)
- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Selectable](../../query-language/types/Selectable.md)
- [`with_serial`](../../query-language/types/Selectable.md#with_serial)
- [ConcurrencyControl](../../query-language/types/ConcurrencyControl.md)
- [view](./view.md)
- [update_view](./update-view.md)
- [update](./update.md)
- [lazy_update](./lazy-update.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/TableOperations.html#select(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.select)
