---
title: AggUnique
---

`AggUnique` returns an aggregation that computes the single unique value of each input column. Pass the aggregation to [`aggBy`](./aggBy.md), which computes one result for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group. `AggUnique` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

For each group, the result is:

- the single unique value contained in each specified column,
- `null`, if the group contains only null values,
- or the `nonUniqueSentinel` value (`null` by default), if the group contains more than one distinct value.

To collect every distinct value in each group instead, use [`AggDistinct`](./AggDistinct.md).

## Syntax

```groovy syntax
AggUnique(includeNulls, nonUniqueSentinel, pairs...)
AggUnique(includeNulls, pairs...)
AggUnique(pairs...)
```

## Parameters

<ParamTable>
<Param name="includeNulls" type="boolean" optional>

Whether a null counts as a distinct value when determining uniqueness. When `true`, a group that contains both a non-null value and a null is non-unique and returns `nonUniqueSentinel`. When omitted, as in `AggUnique(pairs...)`, the value is `false`. For `float` and `double` columns, `NaN` is handled the same way as null: it is ignored by default, so a group that contains only `NaN` and null values returns `null`, and it counts as a distinct value when `includeNulls` is `true`.

</Param>
<Param name="nonUniqueSentinel" type="UnionObject" optional>

The value to output for groups that contain more than one distinct value. When omitted, as in `AggUnique(pairs...)` or `AggUnique(includeNulls, pairs...)`, the value is `null`.

Create the value with [`UnionObject.of`](/core/javadoc/io/deephaven/api/object/UnionObject.html), for example `UnionObject.of("N/A")`. The value must be compatible with the type of the aggregated column. For example, use a string for a `String` column, and a number within the range of the column's type for a numeric column.

</Param>
<Param name="pairs" type="String...">

The input/output column names to compute uniqueness for. To apply the same aggregation to every column that isn't a key column, pass [`AggSpec.unique`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#unique()) or [`AggSpec.unique(includeNulls, nonUniqueSentinel)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#unique(boolean,java.lang.Object)) to [`aggAllBy`](./AggAllBy.md) instead.

- `"X"` outputs the single unique value in the `X` column for each group.
- `"Y = X"` outputs the single unique value in the `X` column for each group and renames it to `Y`.
- `"X", "A = B"` outputs the single unique value in the `X` column and the single unique value in the `B` column, renamed to `A`, for each group.

</Param>
</ParamTable>

> [!CAUTION]
> An aggregation that does not rename its result writes it to a column with the input column's name. Two aggregations on the same column therefore need different output names, or [`aggBy`](./aggBy.md) throws an error. For example, `table.aggBy([AggUnique("X"), AggDistinct("X")])` throws an error, because both `AggUnique` and the [distinct](./AggDistinct.md) aggregation write column `X`.

## Returns

An aggregation that computes the single unique value of each input column for each group. If a group contains only nulls, the result is `null`. If it contains more than one distinct value, the result is the `nonUniqueSentinel` value (`null` by default).

When the source table is refreshing, the result updates as rows are added, removed, or modified. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## Examples

In the following example, `AggUnique` returns the single unique value of `Y` for each group of `X`.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggUnique

source = newTable(
    stringCol("X", "A", "A", "B", "B", "B", "C", "C", "D"),
    stringCol("Y", "Q", "Q", "R", "R", null, "S", "T", null)
)

result = source.aggBy([AggUnique("Y")], "X")
```

Group `B` returns `R` because, by default, `AggUnique` does not count nulls as values. Group `C` contains two distinct values and group `D` contains only nulls, so both return `null`.

In the following example, `includeNulls` is `true`, so `AggUnique` counts nulls as values and treats groups that contain both a value and a null as non-unique.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggUnique

source = newTable(
    stringCol("X", "A", "A", "B", "B", "B", "C", "C", "D"),
    stringCol("Y", "Q", "Q", "R", "R", null, "S", "T", null)
)

result = source.aggBy([AggUnique(true, "Y")], "X")
```

Because the null in group `B` counts as a value, group `B` is non-unique, like group `C`. With no sentinel, both return `null`. Group `D` contains only nulls, so it also returns `null`.

In the following example, `AggUnique` counts nulls as values and returns the sentinel `#$#` for each group of `X` that has more than one distinct value of `Y`. The sentinel is in single quotes so that Groovy does not treat `$` as the start of an interpolated expression.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggUnique
import io.deephaven.api.object.UnionObject

source = newTable(
    stringCol("X", "A", "A", "B", "B", "B", "C", "C", "D"),
    stringCol("Y", "Q", "Q", "R", "R", null, "S", "T", null)
)

result = source.aggBy([AggUnique(true, UnionObject.of('#$#'), "Y")], "X")
```

Because the null in group `B` counts as a value, groups `B` and `C` both return `#$#`. Group `D` contains only nulls, so it returns `null`.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`AggAvg`](./AggAvg.md)
- [`AggDistinct`](./AggDistinct.md)
- [`AggSum`](./AggSum.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [`AggSpec` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#unique())
- [`Aggregation` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggUnique(java.lang.String...))
- [`UnionObject` Javadoc](/core/javadoc/io/deephaven/api/object/UnionObject.html)
