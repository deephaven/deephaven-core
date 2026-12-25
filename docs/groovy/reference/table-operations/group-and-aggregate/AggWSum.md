---
title: AggWSum
---

`AggWSum` returns an aggregation that computes the weighted sum of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one weighted sum for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. The weighted sum of a column is the sum of each value multiplied by its weight, which is the value of the weight column `weightColumn` in the same row.

## Syntax

```groovy syntax
AggWSum(String weightColumn, String... pairs)
```

## Parameters

<ParamTable>

<Param name="weightColumn" type="String">

The weight column for the calculation. It must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type, such as a string, `BigInteger`, or `BigDecimal` column, throws an error.

</Param>
<Param name="pairs" type="String...">

The input/output names of source column(s) for the calculations. Pass at least one pair. The source columns must be numeric (`byte`, `short`, `int`, `long`, `float`, or `double`) or `char`. A column of any other type throws an error.

- `"X"` outputs the weighted sum of values in the `X` column for each group.
- `"Y = X"` outputs the weighted sum of values in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the weighted sum of values in the `X` column for each group and the weighted sum of values in the `B` column, renamed to `A`.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggWSum("W", "X"), AggSum("X")])` throws an error, because both `AggWSum` and the [sum](./AggSum.md) aggregation write column `X`. The example under [Examples](#examples) that computes both the weighted and the plain sum renames both outputs to avoid this.

## Returns

An aggregation that computes the weighted sum of each input column for each group. The result column types depend on the types of the weight column and the input column:

- If the weight column is a floating-point type, all result columns are `double`.
- If the weight column is an integral type (including `char`), integral and `char` input columns produce `long` results and floating-point input columns produce `double` results.

The aggregation handles nulls and special values separately for each input column:

- It skips rows where that column's value or the weight is null. If every row in a group has a null value or weight for a column, that column's result for the group is null.
- If a value or its weight in a group is NaN or infinite, that column's result for the group is NaN, even when the other one in that row is null.

> [!CAUTION]
> If the weight column and an input column are both integral, the aggregation does not skip a null in a `byte`, `short`, `int`, or `char` column, and the weighted sum for that group is wrong. To skip those nulls, convert the columns to `long` or `double` first with [`update`](../select/update.md), for example `update("Weight = (long) Weight", "Number = (long) Number")`.

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggWSum`

Use `AggWSum` in [`aggBy`](./aggBy.md) to compute weighted sums of selected columns, rename the output, or compute weighted sums alongside other [aggregations](../../../how-to-guides/combined-aggregations.md) for the same groups. When the weighted sum is the only aggregation you need and you want it for every column except the key columns and the weight column, use [`wsumBy`](./wsumBy.md), which needs no aggregation object. `AggWSum` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

## Examples

In this example, `AggWSum` computes the weighted sum of `Number`, weighted by `Weight`, for each group of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggWSum

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
    intCol("Weight", 1, 2, 1, 3, 2, 1, 4, 1, 2),
)

result = source.aggBy([AggWSum("Weight", "Number")], "X")
```

The result has one row per value of `X`. For `A`, the weighted sum of `Number` is 55 × 1 + 20 × 1 + 50 × 1 = 125. `Number` is a `long` column in the result, because the weight and the input are `int` columns.

In this example, `AggWSum` computes the weighted sum of `Number`, weighted by `Weight`, for each group of `X`, and renames the result to `WSumNumber`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggWSum

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
    intCol("Weight", 1, 2, 1, 3, 2, 1, 4, 1, 2),
)

result = source.aggBy([AggWSum("Weight", "WSumNumber = Number")], "X")
```

The result is the same as in the first example, except that the weighted-sum column is named `WSumNumber` instead of `Number`.

In this example, a single [`aggBy`](./aggBy.md) call combines `AggWSum` with [`AggSum`](./AggSum.md) to compute both the weighted sum (`WSumNumber`) and the plain sum (`Sum`) of `Number` for each group of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggWSum
import static io.deephaven.api.agg.Aggregation.AggSum

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
    intCol("Weight", 1, 2, 1, 3, 2, 1, 4, 1, 2),
)

result = source.aggBy([AggWSum("Weight", "WSumNumber = Number"), AggSum("Sum = Number")], "X")
```

For `A`, `WSumNumber` is 125, the same as in the first example. `Sum` is 55 + 20 + 50 = 125. The two values match because every weight in group `A` is 1. For `B`, `WSumNumber` is 76 × 2 + 230 × 2 + 73 × 4 + 137 × 1 = 1041, and `Sum` is 76 + 230 + 73 + 137 = 516.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`aggBy`](./aggBy.md)
- [`AggAvg`](./AggAvg.md)
- [`AggSum`](./AggSum.md)
- [`AggWAvg`](./AggWAvg.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [`sumBy`](./sumBy.md)
- [`update`](../select/update.md)
- [`wsumBy`](./wsumBy.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggWSum(java.lang.String,java.lang.String...))
