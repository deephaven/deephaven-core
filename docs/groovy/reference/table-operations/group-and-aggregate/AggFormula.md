---
title: AggFormula
---

`AggFormula` returns an aggregation that applies a user-defined formula to each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation). Pass the aggregation to [`aggBy`](./aggBy.md), which groups the rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. The preferred forms take either a formula that names its output column, such as `"Out = min(X)"`, or an output column name and an expression, such as `"Out", "min(X)"`. The form that takes `paramToken` and `columnNames` is deprecated.

> [!NOTE]
> Formula aggregations are not supported on [blink tables](../../../conceptual/table-types.md#specialization-3-blink). To aggregate a blink table's full history, convert it with [`blinkToAppendOnly`](../create/blink-to-append-only.md) first.

## Syntax

```syntax
AggFormula(formula)
AggFormula(columnName, expression)
AggFormula(formula, paramToken, columnNames...)
```

## Parameters

<ParamTable>
<Param name="formula" type="String">

The user-defined [formula](../../../how-to-guides/formulas.md) to apply to each group. The [formula](../../../how-to-guides/formulas.md) can contain any combination of:

- [Built-in functions](../../../how-to-guides/built-in-functions.md) such as `min` and `max`.
- Arithmetic operators such as `*`, `+`, and `/`.
- User-defined [Groovy closures](../../../how-to-guides/groovy-closures.md).

In the `AggFormula(formula)` form, the formula must name its output column in the form `OutputColumn = Expression`. For example, `Out = KeyColumn * max(ValueColumn)` produces an output column named `Out` by multiplying the group's key by the maximum of its `ValueColumn` values. The expression can use any column or literal value:

- A key column, one of the columns that [`aggBy`](./aggBy.md) or [`rollup`](../create/rollup.md) groups by, holds the group's single key value.
- Every other input column holds the group's values as a [vector](../../../conceptual/arrays-vs-vectors.md).

In a [`rollup`](../create/rollup.md), a formula can read a key column only when it is [reaggregating](../create/rollup.md#formula-reaggregation). At the levels that do not group by that column, the key column holds a [vector](../../../conceptual/arrays-vs-vectors.md) instead of a single value. As a result, `X = KeyColumn * max(X)` throws an error, but `X = max(KeyColumn) * max(X)` does not.

In the deprecated `AggFormula(formula, paramToken, columnNames...)` form, the formula uses `paramToken` in place of a column name and does not name an output column. Instead, `columnNames` supplies the input and output columns. Each evaluation of the formula can read only the one input column that `paramToken` stands for.

</Param>
<Param name="columnName" type="String">

The name of the output column. Used with `expression` in the `AggFormula(columnName, expression)` form.

</Param>
<Param name="expression" type="String">

The expression that computes the output column, such as `min(X) + max(Y)`. It follows the same rules as the right-hand side of `formula`.

</Param>
<Param name="paramToken" type="String">

The token in `formula` that stands for each input column. For example, with `paramToken` set to `"each"`, the formula `max(each)` computes the maximum of each column in `columnNames`. Use of this parameter is deprecated. The `paramToken` form is not supported in [rollups](../create/rollup.md).

</Param>
<Param name="columnNames" type="String...">

The source column(s) for the calculations. Used only in the deprecated `paramToken` form.

- `"X"` binds the formula parameter to each group's values in column `X`, and writes the result to column `X`.
- `"Y = X"` binds the formula parameter to each group's values in column `X`, and writes the result to column `Y`.
- `"X", "A = B"` binds the formula parameter to each group's values in columns `X` and `B`, and writes the results to columns `X` and `A`.

Two aggregations that both list `"X"` without a rename produce two output columns named `X`, which results in an error.

</Param>
</ParamTable>

## Returns

An aggregation that evaluates the formula for each group. When the source table ticks, the formula is evaluated again for each group that changes. The `AggFormula(formula)` and `AggFormula(columnName, expression)` forms return a [`Formula`](/core/javadoc/io/deephaven/api/agg/Formula.html) that produces the single output column it names. The deprecated `paramToken` form produces one output column per input column.

In a [rollup](../create/rollup.md), calling [`asReaggregating`](/core/javadoc/io/deephaven/api/agg/Formula.html#asReaggregating()) on the returned [`Formula`](/core/javadoc/io/deephaven/api/agg/Formula.html) makes every level except the lowest apply the formula to the results of the level below it instead of to the source table's values. See [Formula reaggregation](../create/rollup.md#formula-reaggregation). Using a reaggregating formula outside a [rollup](../create/rollup.md) throws an error.

## When to use `AggFormula`

Use a formula aggregation for a calculation that no dedicated aggregation provides. When one does, such as [`AggMin`](./AggMin.md), prefer it: a formula aggregation keeps all of each group's values and evaluates the formula over the whole group every time the group changes, while a dedicated aggregation updates its result incrementally.

## Examples

The following example uses `AggFormula` to calculate several formula aggregations by the `Letter` column. The formulas can read any column or literal value and operate on zero, one, two, and three different columns at a time. `OutA` through `OutD` each name their output column in the formula. `OutE` uses the two-argument form, which takes the output column name and the expression separately.

```groovy order=source,result
source = emptyTable(20).update("X = i", "Y = 2 * i", "Z = 3 * i", "Letter = (X % 2 == 0) ? `A` : `B`")

result = source.aggBy([
    AggFormula("OutA = sqrt(5.0)"),
    AggFormula("OutB = min(X)"),
    AggFormula("OutC = min(X) + max(Y)"),
    AggFormula("OutD = sum(X + Y + Z)"),
    AggFormula("OutE", "max(Y) - min(Y)"),
], "Letter")
```

In this example, the formula reads the key column `Group`. Inside the formula, `Group` holds the group's single key value, while `X` holds the group's values as a [vector](../../../conceptual/arrays-vs-vectors.md), so `Scaled` is the group's key multiplied by its largest `X` value.

```groovy order=source,result
source = emptyTable(20).update("X = i", "Group = i % 2 + 1")

result = source.aggBy([AggFormula("Scaled = Group * max(X)")], "Group")
```

The following example uses `AggFormula` to calculate the minimum of each of the `X`, `Y`, and `Z` columns by the `Letter` column. Each formula names its own output column. [`AggMin`](./AggMin.md) computes the same minimums directly. The last example on this page computes the same minimums with the deprecated `paramToken` form.

```groovy order=source,result
source = emptyTable(20).update("X = i", "Y = 2 * i", "Z = 3 * i", "Letter = (X % 2 == 0) ? `A` : `B`")

result = source.aggBy([AggFormula("MinX = min(X)"), AggFormula("MinY = min(Y)"), AggFormula("MinZ = min(Z)")], "Letter")
```

This example uses `AggFormula` to calculate the [average](./AggAvg.md) of each of the `Y1`, `Y2`, and `Y3` columns by the `Letter` and `Color` columns.

```groovy order=source,result
colors = ["Red", "Blue", "Green"]

source = emptyTable(40).update("X = 0.1 * i", "Y1 = Math.pow(X, 2)", "Y2 = Math.sin(X)", "Y3 = Math.cos(X)", "Letter = (i % 2 == 0) ? `A` : `B`", "Color = (String)colors[i % 3]")

myAgg = [AggFormula("AvgY1 = avg(Y1)"), AggFormula("AvgY2 = avg(Y2)"), AggFormula("AvgY3 = avg(Y3)")]

result = source.aggBy(myAgg, "Letter", "Color")
```

In this example, each formula calls a user-defined [closure](../../../how-to-guides/groovy-closures.md), `colRange`, to compute the range of the `X`, `Y`, and `Z` columns by the `Letter` column. The closure receives each group's values in the column as a [vector](../../../conceptual/arrays-vs-vectors.md).

> [!NOTE]
> When the formula calls a closure, the result column is of type `java.lang.Object` unless the [formula string](../../../how-to-guides/formulas.md) includes an explicit typecast. This example casts the result to `int`.

```groovy order=source,result
source = emptyTable(20).update("X = i", "Y = 2 * i", "Z = 3 * i", "Letter = (X % 2 == 0) ? `A` : `B`")

colRange = {x -> x.max() - x.min()}

myAgg = [AggFormula("RangeX = (int)colRange(X)"), AggFormula("RangeY = (int)colRange(Y)"), AggFormula("RangeZ = (int)colRange(Z)")]

result = source.aggBy(myAgg, "Letter")
```

The following example uses the deprecated `paramToken` form to calculate the same `MinX`, `MinY`, and `MinZ` columns as the `AggMin` comparison example above. Setting `paramToken` to `"each"` makes `each` stand for each group's values in an input column, and `columnNames` names the input and output columns.

```groovy order=source,result
source = emptyTable(20).update("X = i", "Y = 2 * i", "Z = 3 * i", "Letter = (X % 2 == 0) ? `A` : `B`")

result = source.aggBy([AggFormula("min(each)", "each", "MinX = X", "MinY = Y", "MinZ = Z")], "Letter")
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [Groovy closures in queries](../../../how-to-guides/groovy-closures.md)
- [Arrays](../../../how-to-guides/work-with-arrays.md)
- [How to create a rollup table](../../../how-to-guides/rollup-table.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [`aggBy`](./aggBy.md)
- [`AggAvg`](./AggAvg.md)
- [`AggMin`](./AggMin.md)
- [`blinkToAppendOnly`](../create/blink-to-append-only.md)
- [`emptyTable`](../create/emptyTable.md)
- [`rollup`](../create/rollup.md)
- [`update`](../select/update.md)
- [`AggFormula` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggFormula(java.lang.String))
- [`Formula` Javadoc](/core/javadoc/io/deephaven/api/agg/Formula.html)
