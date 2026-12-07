---
title: "sum_"
---

`agg.sum_` returns an aggregation that computes the sum of each input column. Pass the aggregation to [`agg_by`](./aggBy.md), which computes one sum for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns named in its `by` argument. When you pass no key columns, the whole table is one group.

- **Column types:** each input column must be numeric (`byte`, `short`, `int`, `long`, `float`, `double`, `BigInteger`, or `BigDecimal`), `char`, or Boolean. Any other type, such as a string column, results in an error.
- **Null values:** `agg.sum_` ignores null values. A group whose values are all null has a null sum.
- **NaN values:** in a `float` or `double` column, a `NaN` value makes the group's sum `NaN`. Positive and negative infinity in the same group also give `NaN`, and either one alone gives that infinity.
- **Boolean columns:** the sum is the number of `true` values in each group.

> [!NOTE]
> The trailing underscore keeps `sum_` from shadowing the Python built-in function `sum`.

## Syntax

```python syntax
sum_(cols: str | Sequence[str] | None = None) -> Aggregation
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" optional>

The source column(s) for the calculations. Leave it out only when you pass this aggregation to [`agg_all_by`](./AggAllBy.md), which applies it to every column that isn't a key column.

- `["X"]` outputs the total sum of values in the `X` column for each group.
- `["Y = X"]` outputs the total sum of values in the `X` column for each group and renames it to `Y`.
- `["X", "A = B"]` outputs the total sum of values in the `X` column for each group, and the total sum of values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`agg_by`](./aggBy.md) raises an error. For example, `table.agg_by([agg.sum_(cols=["X"]), agg.avg(cols=["X"])])` raises an error, because both `agg.sum_` and the [average](./AggAvg.md) aggregation write column `X`. The last example under [Examples](#examples) renames both outputs to avoid this.

## Returns

An aggregation that computes the sum of each input column for each group. Sums of `byte`, `short`, `int`, `long`, `char`, and Boolean columns are `long`. Sums of `float`, `double`, `BigInteger`, and `BigDecimal` columns keep the input type.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `agg.sum_`

Use `agg.sum_` to sum selected columns, rename the output, or compute the sum alongside other [aggregations](../../../how-to-guides/combined-aggregations.md) in one [`agg_by`](./aggBy.md) call. To sum every column that isn't a key column and compute nothing else, [`sum_by`](./sumBy.md) is shorter. `sum_by` gives the same result as passing `agg.sum_` with no columns to [`agg_all_by`](./AggAllBy.md). `agg.sum_` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `agg.sum_` sums `Number` for each group of `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.sum_(cols=["Number"])], by=["X"])
```

In this example, `agg.sum_` sums `Number` for each group of `X` and names the output column `Z`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.sum_(cols=["Z = Number"])], by=["X"])
```

This example is the same as the previous one, but groups by both `X` and `Y`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by([agg.sum_(cols=["Z = Number"])], by=["X", "Y"])
```

In this example, `agg.sum_` skips the null values in `Number`, so group `A` sums to 5, and group `C`, whose only value is null, has a null sum. The sum of the Boolean `Flag` column counts the `true` values in each group.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col, bool_col
from deephaven.constants import NULL_INT
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "A", "B", "B", "C"]),
        int_col("Number", [5, NULL_INT, 7, 3, NULL_INT]),
        bool_col("Flag", [True, False, True, True, None]),
    ]
)

result = source.agg_by([agg.sum_(cols=["Number", "Flag"])], by=["X"])
```

In this example, `agg.sum_` sums `Number` and [`agg.max_`](./AggMax.md) finds the maximum `Number` for each group of `X`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven import agg

source = new_table(
    [
        string_col("X", ["A", "B", "A", "C", "B", "A", "B", "B", "C"]),
        string_col("Y", ["M", "N", "O", "N", "P", "M", "O", "P", "M"]),
        int_col("Number", [55, 76, 20, 130, 230, 50, 73, 137, 214]),
    ]
)

result = source.agg_by(
    [agg.sum_(cols=["SumNumber = Number"]), agg.max_(cols=["MaxNumber = Number"])],
    by=["X"],
)
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`agg.avg`](./AggAvg.md)
- [`agg.max_`](./AggMax.md)
- [`agg_all_by`](./AggAllBy.md)
- [`agg_by`](./aggBy.md)
- [`bool_col`](../create/boolCol.md)
- [`int_col`](../create/intCol.md)
- [`new_table`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`string_col`](../create/stringCol.md)
- [`sum_by`](./sumBy.md)
- [Pydoc](/core/pydoc/code/deephaven.agg.html#deephaven.agg.sum_)
