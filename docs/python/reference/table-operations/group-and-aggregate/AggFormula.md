---
title: formula
---

`agg.formula` returns an aggregation that applies a user-defined formula to each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation). Pass the aggregation to [`agg_by`](./aggBy.md), which groups the rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group. The preferred form takes only a formula, which names its output column and its input columns. The form that takes `formula_param` and `cols` is deprecated.

> [!NOTE]
> Formula aggregations are not supported on [blink tables](../../../conceptual/table-types.md#specialization-3-blink). To aggregate a blink table's full history, convert it with [`blink_to_append_only`](../create/blink-to-append-only.md) first.

## Syntax

```syntax
formula(formula: str, formula_param: str | None = None, cols: str | Sequence[str] | None = None, reaggregating: bool = False) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="formula" type="str">

The user-defined [formula](../../../how-to-guides/formulas.md) to apply to each group. The [formula](../../../how-to-guides/formulas.md) can contain any combination of:

- [Built-in functions](../../../how-to-guides/built-in-functions.md) such as `min` and `max`.
- Arithmetic operators such as `*`, `+`, and `/`.
- User-defined [Python functions](../../../how-to-guides/python-functions.md).

If `formula_param` is `None`, the formula names its output column in the form `OutputColumn = Expression`. For example, `Out = min(X) + max(Y)` produces an output column named `Out` from the `X` and `Y` columns. The expression can use any column or literal value:

- A key column, which is a column passed to the `by` argument of [`agg_by`](./aggBy.md) or [`rollup`](../create/rollup.md), holds the group's single key value.
- Every other input column holds the group's values as a [vector](../../../conceptual/arrays-vs-vectors.md).

In a [`rollup`](../create/rollup.md), a formula can read a key column only when `reaggregating` is `True`. At the levels that do not group by that column, the key column holds a [vector](../../../conceptual/arrays-vs-vectors.md) instead of a single value. As a result, `X = Key * max(X)` raises an error, but `X = max(Key) * max(X)` does not.

In the deprecated form, where `formula_param` is not `None`, the formula uses `formula_param` in place of a column name and does not name an output column. Instead, `cols` supplies the input and output columns. Each evaluation of the formula can read only the one input column that `formula_param` stands for.

</Param>
<Param name="formula_param" type="str | None" optional>

The token in `formula` that stands for each input column. For example, with `formula_param="each"`, the formula `max(each)` computes the maximum of each column in `cols`. Use of this parameter is deprecated. The `formula_param` form is not supported in [rollups](../create/rollup.md).

</Param>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Only valid when `formula_param` is provided, and deprecated along with it.

- `["X"]` binds the formula parameter to each group's values in column `X`, and writes the result to column `X`.
- `["Y = X"]` binds the formula parameter to each group's values in column `X`, and writes the result to column `Y`.
- `["X", "A = B"]` binds the formula parameter to each group's values in columns `X` and `B`, and writes the results to columns `X` and `A`.

Two aggregations that both list `X` without a rename produce two output columns named `X`, which results in an error.

</Param>
<Param name="reaggregating" type="bool" optional>

Applies only in [rollups](../create/rollup.md). When `True`, every level except the lowest applies the formula to the results of the level below it instead of to the source table's values. See [Formula reaggregation](../create/rollup.md#formula-reaggregation). The default is `False`.

- Outside a [rollup](../create/rollup.md), `True` raises an error.
- When `formula_param` is provided, `reaggregating` is ignored.

</Param>
</ParamTable>

## Returns

An aggregation that evaluates the formula for each group. When the source table ticks, the formula is evaluated again for each group that changes. With the formula-only form, it produces the single output column named in the formula. With the deprecated `formula_param` form, it produces one output column per input column.

## When to use `agg.formula`

Use a formula aggregation for a calculation that no dedicated aggregation provides. When one does, such as [`agg.min_`](./AggMin.md), prefer it: a formula aggregation keeps all of each group's values and evaluates the formula over the whole group every time the group changes, while a dedicated aggregation updates its result incrementally.

## Examples

The following example uses `agg.formula` to calculate several formula aggregations by the `Letter` column. Each formula names its output column and can read any column or literal value. The specified formulas operate on zero, one, two, and three different columns at a time.

```python order=source,result
from deephaven import empty_table
from deephaven import agg

source = empty_table(20).update(
    ["X = i", "Y = 2 * i", "Z = 3 * i", "Letter = (X % 2 == 0) ? `A` : `B`"]
)

result = source.agg_by(
    [
        agg.formula(formula="OutA = sqrt(5.0)"),
        agg.formula(formula="OutB = min(X)"),
        agg.formula(formula="OutC = min(X) + max(Y)"),
        agg.formula(formula="OutD = sum(X + Y + Z)"),
    ],
    by=["Letter"],
)
```

In this example, the formula reads the key column `Group`. Inside the formula, `Group` holds the group's single key value, while `X` holds the group's values as a [vector](../../../conceptual/arrays-vs-vectors.md), so `Scaled` is the group's key multiplied by its largest `X` value.

```python order=source,result
from deephaven import empty_table
from deephaven import agg

source = empty_table(20).update(["X = i", "Group = i % 2 + 1"])

result = source.agg_by([agg.formula(formula="Scaled = Group * max(X)")], by=["Group"])
```

This example uses `agg.formula` to calculate the minimum of each of the `X`, `Y`, and `Z` columns by the `Letter` column. Each formula names its own output column. [`agg.min_`](./AggMin.md) computes the same minimums directly. The last example on this page computes the same minimums with the deprecated `formula_param` form.

```python order=source,result
from deephaven import empty_table
from deephaven import agg

source = empty_table(20).update(
    ["X = i", "Y = 2 * i", "Z = 3 * i", "Letter = (X % 2 == 0) ? `A` : `B`"]
)

result = source.agg_by(
    [
        agg.formula(formula="MinX = min(X)"),
        agg.formula(formula="MinY = min(Y)"),
        agg.formula(formula="MinZ = min(Z)"),
    ],
    by=["Letter"],
)
```

This example uses `agg.formula` to calculate the [average](./AggAvg.md) of each of the `Y1`, `Y2`, and `Y3` columns by the `Letter` and `Color` columns. A list comprehension builds one `agg.formula` aggregation per column.

```python order=source,result
from deephaven import empty_table
from deephaven import agg

colors = ["Red", "Blue", "Green"]

formulas = [
    "X = 0.1 * i",
    "Y1 = Math.pow(X, 2)",
    "Y2 = Math.sin(X)",
    "Y3 = Math.cos(X)",
]
grouping_cols = ["Letter = (i % 2 == 0) ? `A` : `B`", "Color = (String)colors[i % 3]"]

source = empty_table(40).update(formulas + grouping_cols)

my_agg = [agg.formula(formula=f"AvgY{idx} = avg(Y{idx})") for idx in range(1, 4)]

result = source.agg_by(aggs=my_agg, by=["Letter", "Color"])
```

In this example, each formula calls a [user-defined function](../../../how-to-guides/python-functions.md), `col_range`, to calculate the range of the `X`, `Y`, and `Z` columns by the `Letter` column. The function receives each group's values in the column as an array. Its `-> int` return [type hint](../../../how-to-guides/python-functions.md#type-hints) makes the `RangeX`, `RangeY`, and `RangeZ` columns type `long`.

```python order=source,result
from deephaven import empty_table
from deephaven import agg


def col_range(values) -> int:
    return max(values) - min(values)


source = empty_table(20).update(
    ["X = i", "Y = 2 * i", "Z = 3 * i", "Letter = (X % 2 == 0) ? `A` : `B`"]
)

result = source.agg_by(
    [
        agg.formula(formula="RangeX = col_range(X)"),
        agg.formula(formula="RangeY = col_range(Y)"),
        agg.formula(formula="RangeZ = col_range(Z)"),
    ],
    by=["Letter"],
)
```

The following example uses the deprecated `formula_param` form to calculate the same `MinX`, `MinY`, and `MinZ` columns as the `agg.min_` comparison example above. Setting `formula_param` to `"each"` makes `each` stand for each group's values in an input column, and `cols` names the input and output columns.

```python order=source,result
from deephaven import empty_table
from deephaven import agg

source = empty_table(20).update(
    ["X = i", "Y = 2 * i", "Z = 3 * i", "Letter = (X % 2 == 0) ? `A` : `B`"]
)

result = source.agg_by(
    agg.formula(
        formula="min(each)",
        formula_param="each",
        cols=["MinX = X", "MinY = Y", "MinZ = Z"],
    ),
    by=["Letter"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [Python functions in query strings](../../../how-to-guides/python-functions.md)
- [Arrays](../../../how-to-guides/work-with-arrays.md)
- [How to create a rollup table](../../../how-to-guides/rollup-table.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [`agg_by`](./aggBy.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.min_`](./AggMin.md)
- [`blink_to_append_only`](../create/blink-to-append-only.md)
- [`empty_table`](../create/emptyTable.md)
- [`rollup`](../create/rollup.md)
- [`update`](../select/update.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.formula)
