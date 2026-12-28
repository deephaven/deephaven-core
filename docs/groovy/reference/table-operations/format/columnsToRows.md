---
title: columnsToRows
---

The `columnsToRows` method converts a table's columns into rows, reshaping a wide table into a long one (an operation also called unpivoting or melting). It is a static method of the [`ColumnsToRowsTransform`](/core/javadoc/io/deephaven/engine/table/impl/util/ColumnsToRowsTransform.html) class. Groovy scripts do not import that class by default, so import it with `import io.deephaven.engine.table.impl.util.ColumnsToRowsTransform`.

The input columns that become rows are the transposed columns. The result replaces them with two kinds of columns:

- A label column identifies the transposed column that each value came from. By default it holds the column's name. The `labels` parameter supplies other labels.
- One or more value columns hold the values from the transposed columns.

Each row of the source table becomes one output row for each label.

## When to use

Use `columnsToRows` to turn several columns that hold the same kind of value — such as bid, ask, and last prices — into rows with a label column and one or more value columns. To reshape in the other direction, turning the distinct values of a column into new columns, use [`keyedTranspose`](./keyedTranspose.md), which aggregates the values for each combination of row and column keys.

[`update`](../select/update.md) followed by [`ungroup`](../group-and-aggregate/ungroup.md) can produce the same labels and values, but that approach has two costs. It builds a label array and a value array for every source row, which adds overhead. It also keeps the original columns, so a separate [`dropColumns`](../select/drop-columns.md) call must remove them. `columnsToRows` creates no arrays and drops the transposed columns.

`columnsToRows` has three overloads, shown in this order under [Syntax](#syntax):

- The first takes the columns to transpose and uses their names as labels.
- The second takes a `labels` array. Use it when the column names are not the desired labels.
- The third takes several value columns, each fed by its own group of same-typed columns. Use it when more than one value column is needed, for example because the columns to transpose do not all share one type. Every group must have the same number of columns, one for each label.

## Syntax

```
ColumnsToRowsTransform.columnsToRows(source, labelColumn, valueColumn, transposeColumns...)
ColumnsToRowsTransform.columnsToRows(source, labelColumn, valueColumn, labels, transposeColumns)
ColumnsToRowsTransform.columnsToRows(source, labelColumn, valueColumns, labels, transposeColumns)
```

## Parameters

<ParamTable>
<Param name="source" type="Table">

The source table that contains the columns to transpose.

</Param>
<Param name="labelColumn" type="String">

The output column name for the label column.

</Param>
<Param name="valueColumn" type="String">

Used by the first two overloads. The output column name for the value column.

</Param>
<Param name="valueColumns" type="String[]">

Used by the third overload. The output column names for the value columns. It must contain at least one name, and `transposeColumns` must have one inner array for each name. Otherwise, `columnsToRows` throws an `IllegalArgumentException`.

</Param>
<Param name="labels" type="String[]">

Used by the second and third overloads. The labels for the transposed columns. Each label applies to the transposed column at the same position. In the second overload, `labels` must have the same length as `transposeColumns`. In the third overload, it must have the same length as each inner array of `transposeColumns`. If the lengths differ, `columnsToRows` throws an `IllegalArgumentException`.

</Param>
<Param name="transposeColumns" type="String...">

Used by the first overload, with `valueColumn` and no `labels`. The names of the columns to transpose. Each column's name is its label. All of these columns must have the same type. If they do not, `columnsToRows` throws an `IllegalArgumentException`.

</Param>
<Param name="transposeColumns" type="String[]">

Used by the second overload, with `valueColumn` and `labels`. The names of the columns to transpose. This array must have the same length as `labels`. All of these columns must have the same type. If they do not, `columnsToRows` throws an `IllegalArgumentException`.

</Param>
<Param name="transposeColumns" type="String[][]">

Used by the third overload, with `valueColumns` and `labels`. An array of arrays that must have one inner array for each name in `valueColumns`, in the same order. Each inner array lists the input columns that feed the matching output value column. The columns in each inner array must have the same type. If they do not, `columnsToRows` throws an `IllegalArgumentException`. Each inner array must have the same length as `labels`.

</Param>
</ParamTable>

## Returns

A new table with one row for each combination of source row and label. If `source` is [refreshing](../../../conceptual/table-types.md), the result is too: it updates as rows are added to, removed from, or modified in `source`. The result contains these columns, in this order:

- Every source column that is not transposed appears first, in source order. Each value repeats on every row produced from its source row.
- `labelColumn` is a `String` column that holds the label.
- Each value column has the same type as the transposed columns that feed it. On each row, it holds the value from the transposed column that matches that row's label, as described under `labels` and `transposeColumns`.

## Examples

The following example uses the first and second overloads, which produce one value column. A table with one column each for `Bid`, `Ask`, and `Last` becomes a table with three rows per symbol. `result` uses the column names as labels, and the call that creates `resultLabeled` passes its own labels.

```groovy order=result,resultLabeled,source
import io.deephaven.engine.table.impl.util.ColumnsToRowsTransform

source = newTable(
    stringCol("Sym", "AAPL", "SPY"),
    doubleCol("Bid", 189.5, 512.1),
    doubleCol("Ask", 189.7, 512.3),
    doubleCol("Last", 189.6, 512.2)
)

result = ColumnsToRowsTransform.columnsToRows(source, "Quote", "Price", "Bid", "Ask", "Last")

resultLabeled = ColumnsToRowsTransform.columnsToRows(
    source,
    "Quote",
    "Price",
    ["Bid price", "Ask price", "Last price"] as String[],
    ["Bid", "Ask", "Last"] as String[]
)
```

In both results, `Sym` repeats on each of the three rows for its symbol, and `Price` holds the `Bid`, `Ask`, and `Last` values. The `Quote` column holds `Bid`, `Ask`, and `Last` in `result`, and `Bid price`, `Ask price`, and `Last price` in `resultLabeled`.

The following example uses the third overload, which produces one value column for each name in `valueColumns`. `Val1`, `Val2`, and `Val3` are `int` columns, and `D1`, `D2`, and `D3` are `double` columns. They cannot share a single value column, so each type gets its own.

```groovy order=result,source
import io.deephaven.engine.table.impl.util.ColumnsToRowsTransform

source = newTable(
    stringCol("Sym", "AAPL", "SPY"),
    intCol("Val1", 1, 2),
    doubleCol("D1", 7.7, 8.8),
    doubleCol("D2", 9.9, 10.1),
    intCol("Val2", 3, 4),
    intCol("Val3", 5, 6),
    doubleCol("D3", 11.11, 12.12)
)

result = ColumnsToRowsTransform.columnsToRows(
    source,
    "Name",
    ["IntVal", "DubVal"] as String[],
    ["A", "B", "C"] as String[],
    [["Val1", "Val2", "Val3"], ["D1", "D2", "D3"]] as String[][]
)
```

Each source row becomes three rows labeled `A`, `B`, and `C` in the `Name` column. Labels pair with columns by position in each inner array, not by the order of the columns in `source`: the `A` row holds `Val1` and `D1`, the `B` row holds `Val2` and `D2`, and the `C` row holds `Val3` and `D3`. `Sym` repeats on each row.

## Related documentation

- [Group and ungroup data](../../../how-to-guides/grouping-data.md)
- [Keyed transpose](../../../how-to-guides/keyed-transpose.md)
- [`doubleCol`](../create/doubleCol.md)
- [`dropColumns`](../select/drop-columns.md)
- [`intCol`](../create/intCol.md)
- [`keyedTranspose`](./keyedTranspose.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`ungroup`](../group-and-aggregate/ungroup.md)
- [`update`](../select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/impl/util/ColumnsToRowsTransform.html)
