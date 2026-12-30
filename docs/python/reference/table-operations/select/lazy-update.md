---
title: lazy_update
---

The `lazy_update` method creates a new table that adds or replaces one column for each [formula](../../../how-to-guides/formulas.md).

`lazy_update` computes column [formulas](../../../how-to-guides/formulas.md) on demand. It computes nothing for a cell until that cell is read. It caches each result in memory, keyed by the formula's input values, so it computes each formula only once for each distinct set of input values.

A null result in an object column, such as a `String` column, is not cached, so the formula runs again each time those inputs are read. Null values in primitive columns, such as numeric columns, are cached like any other value.

> [!NOTE]
> `lazy_update`, [`update_view`](./update-view.md), and [`update`](./update.md) take the same [formula strings](../../../how-to-guides/formulas.md), and [`update`](./update.md) also accepts [`Selectable`](../../query-language/types/Selectable.md) objects. For deterministic formulas, they return tables with the same values.

> [!CAUTION]
> If a formula calls a non-deterministic method, such as one that returns a random number or the current time, `lazy_update` returns the same cached value for every row with the same input values. Use [`update`](./update.md) for such formulas instead, or [`select`](./select.md) if the result needs only the listed columns.

## When to use `lazy_update`

Use `lazy_update` when the formula inputs have few distinct values. In that case, `lazy_update`:

- Uses less memory than [`update`](./update.md), which stores one result for every row.
- Requires less computation than [`update_view`](./update-view.md), which runs the formula each time a cell is read.

When the inputs have many distinct values, [`update`](./update.md) uses less memory: `lazy_update` stores each set of inputs and its result in a map, whereas [`update`](./update.md) stores results more compactly in an array. A formula that uses the [special variables](../../query-language/variables/special-variables.md) `i`, `ii`, or `k` has a different input for every row, so [`update`](./update.md) is the better choice.

`lazy_update` never evicts cached values, so on a [ticking table](../../../conceptual/table-update-model.md) the cache grows with every new distinct set of input values. Its advantage over [`update`](./update.md) holds only while the number of distinct inputs stays small over the table's lifetime.

`lazy_update` does not cache [Python function](../../../how-to-guides/python-functions.md) calls that the engine [vectorizes](../../../conceptual/python-java-boundary.md#vectorize-the-python-calls-you-keep). For those calls, the formula runs each time a cell is read, as it does in [`update_view`](./update-view.md), so `lazy_update` gives no advantage.

The engine usually vectorizes a formula that is a single call to a Python function, such as `Y = f(C)`, in which every argument is a column, a variable, or a constant. A vectorized call crosses into Python once for each chunk of rows instead of once for each row. Python function calls that do not meet the [vectorization requirements](../../../conceptual/python-java-boundary.md#vectorize-the-python-calls-you-keep) are cached normally.

## Syntax

```python syntax
lazy_update(formulas: str | Sequence[str]) -> Table
```

## Parameters

<ParamTable>
<Param name="formulas" type="str | Sequence[str]">

[Formulas](../../../how-to-guides/formulas.md) to compute columns in the new table; e.g., `"X = A * sqrt(B)"`.

</Param>
</ParamTable>

## Returns

A new table that includes the source table's columns plus the columns the formulas define. A formula that names an existing column replaces it. As with [`update`](./update.md) and [`update_view`](./update-view.md), the new table references the source table's existing columns instead of copying them.

## Examples

The following example adds column `Y`, the square root of column `C`. Column `C` contains only the values 2 and 5, so the engine calls [`sqrt`](../../query-language/query-library/auto-imported/math.md) only twice: once for each value, the first time a consumer, such as the table display, reads a row with that value. `lazy_update` caches both results and reuses them for the remaining rows.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["The", "At", "Is", "On"]),
        int_col("B", [1, 2, 3, 4]),
        int_col("C", [5, 2, 5, 5]),
    ]
)

result = source.lazy_update(formulas=["Y = sqrt(C)"])
```

## Related documentation

- [Incremental update model](../../../conceptual/table-update-model.md)
- [The Python-Java boundary and how it affects query efficiency](../../../conceptual/python-java-boundary.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Formulas](../../../how-to-guides/formulas.md)
- [Python functions in query strings](../../../how-to-guides/python-functions.md)
- [Select and create columns](../../../how-to-guides/use-select-view-update.md)
- [Choose the right selection method](../../../how-to-guides/use-select-view-update.md#choose-the-right-column-selection-method)
- [Cache results with `lazy_update`](../../../how-to-guides/use-select-view-update.md#cache-results-with-lazy_update)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`select`](./select.md)
- [`Selectable`](../../query-language/types/Selectable.md)
- [Special variables and constants](../../query-language/variables/special-variables.md)
- [`sqrt`](../../query-language/query-library/auto-imported/math.md)
- [`string_col`](../create/stringCol.md)
- [`update`](./update.md)
- [`update_view`](./update-view.md)
- [`lazy_update` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.lazy_update)
- [`lazyUpdate` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#lazyUpdate(java.lang.String...))
- [`Selectable` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Selectable)
