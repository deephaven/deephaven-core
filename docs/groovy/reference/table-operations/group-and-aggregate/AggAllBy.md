---
title: aggAllBy
---

`aggAllBy` groups a table's rows by its key columns and applies one [aggregation](../../../conceptual/aggregations.md) to every column that is not a key column. The result has one row for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation). When you pass no key columns, the whole table is one group.

## Syntax

```groovy syntax
aggAllBy(spec)
aggAllBy(spec, groupByColumns...)
aggAllBy(spec, groupByColumns)
```

## Parameters

<ParamTable>
<Param name="spec" type="AggSpec">

The [`AggSpec`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html) to apply to every column that is not a key column. An `AggSpec` holds only an aggregation's options, not the columns it aggregates, so `aggAllBy` takes an `AggSpec` rather than an [`Aggregation`](/core/javadoc/io/deephaven/api/agg/Aggregation.html). See [AggSpec options](#aggspec-options).

</Param>
<Param name="groupByColumns" type="String..." optional>

The key column names. When omitted, `aggAllBy` aggregates all rows into a single group.

</Param>
<Param name="groupByColumns" type="ColumnName..." optional>

The key column names. When omitted, `aggAllBy` aggregates all rows into a single group.

</Param>
<Param name="groupByColumns" type="Collection<String>" optional>

The key column names. An empty collection aggregates all rows into a single group.

</Param>
</ParamTable>

## Returns

A new table with one row per group. It holds the key columns and one column for each other source column. Each of those columns keeps its source name and holds that column's aggregated value. For [`AggSpec.wavg`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#wavg(java.lang.String)) or [`AggSpec.wsum`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#wsum(java.lang.String)), the result leaves out the weight column. Most aggregations also leave out the hidden columns that hold [table formatting](../../../how-to-guides/format-columns.md). The exceptions, which keep them, are [`AggSpec.distinct`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#distinct()), [`AggSpec.first`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#first()), [`AggSpec.freeze`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#freeze()), [`AggSpec.last`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#last()), [`AggSpec.max`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#max()), [`AggSpec.min`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#min()), [`AggSpec.sortedFirst`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedFirst(java.lang.String...)), [`AggSpec.sortedLast`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedLast(java.lang.String...)), and [`AggSpec.unique`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#unique()).

`aggAllBy` throws an `IllegalArgumentException` if:

- No columns remain to aggregate.
- The spec names a column that the table does not have, such as a weight or sort column.

`aggAllBy` throws an `UnsupportedOperationException` if the spec does not support a column's type, such as [`AggSpec.avg`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#avg()) on a string column.

## `AggSpec` options

The following [`AggSpec`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html) factory methods create a spec that `aggAllBy` accepts:

- [`AggSpec.absSum`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#absSum())
- [`AggSpec.approximatePercentile(percentile)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#approximatePercentile(double))
- [`AggSpec.approximatePercentile(percentile, compression)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#approximatePercentile(double,double))
- [`AggSpec.avg`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#avg())
- [`AggSpec.countDistinct`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#countDistinct())
- [`AggSpec.countDistinct(countNulls)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#countDistinct(boolean))
- [`AggSpec.distinct`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#distinct())
- [`AggSpec.distinct(includeNulls)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#distinct(boolean))
- [`AggSpec.first`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#first())
- [`AggSpec.formula(formula, paramToken)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#formula(java.lang.String,java.lang.String)) (deprecated)
- [`AggSpec.freeze`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#freeze()) (each group can have only one row)
- [`AggSpec.group`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#group())
- [`AggSpec.last`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#last())
- [`AggSpec.max`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#max())
- [`AggSpec.max(ignoreNaN)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#max(boolean))
- [`AggSpec.median`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#median())
- [`AggSpec.median(averageEvenlyDivided)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#median(boolean))
- [`AggSpec.median(averageEvenlyDivided, ignoreNaN)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#median(boolean,boolean))
- [`AggSpec.min`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#min())
- [`AggSpec.min(ignoreNaN)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#min(boolean))
- [`AggSpec.percentile(percentile)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#percentile(double))
- [`AggSpec.percentile(percentile, averageEvenlyDivided)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#percentile(double,boolean))
- [`AggSpec.percentile(percentile, averageEvenlyDivided, ignoreNaN)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#percentile(double,boolean,boolean))
- [`AggSpec.sortedFirst(columns...)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedFirst(java.lang.String...))
- [`AggSpec.sortedFirst(columns)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedFirst(java.util.Collection))
- [`AggSpec.sortedLast(columns...)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedLast(java.lang.String...))
- [`AggSpec.sortedLast(columns)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sortedLast(java.util.Collection))
- [`AggSpec.std`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#std())
- [`AggSpec.sum`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#sum())
- [`AggSpec.tDigest`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#tDigest())
- [`AggSpec.tDigest(compression)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#tDigest(double))
- [`AggSpec.unique`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#unique())
- [`AggSpec.unique(includeNulls, nonUniqueSentinel)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#unique(boolean,java.lang.Object)) with an `Object` sentinel
- [`AggSpec.unique(includeNulls, nonUniqueSentinel)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#unique(boolean,io.deephaven.api.object.UnionObject)) with a [`UnionObject`](/core/javadoc/io/deephaven/api/object/UnionObject.html) sentinel
- [`AggSpec.var`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#var())
- [`AggSpec.wavg(weightColumn)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#wavg(java.lang.String))
- [`AggSpec.wsum(weightColumn)`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#wsum(java.lang.String))

`AggSpec.formula` is deprecated. Instead, use [`aggBy`](./aggBy.md) with one [`AggFormula`](./AggFormula.md) per column, such as `AggFormula("Number = median(Number)")`.

For details on each option, see the [`AggSpec` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html).

## When to use `aggAllBy`

Use `aggAllBy` to apply the same [aggregation](../../../conceptual/aggregations.md) to every column that is not a key column, keeping the original column names. To apply different [aggregations](../../../conceptual/aggregations.md) to different columns, or to rename the output columns, use [`aggBy`](./aggBy.md).

## Examples

In this example, `aggAllBy` uses [`AggSpec.median`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#median()) to return the [median](./AggMed.md) of each column that is not a key column (`Y` and `Number`), grouped by `X`.

```groovy order=source,result
import io.deephaven.api.agg.spec.*

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "A", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "M", "N", "N", "M", "O", "P", "N", "M", "N", "M", "N", "N", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 55, 130, 230, 50, 76, 137, 214, 55, 76, 55, 130, 230, 50, 76, 137, 214),
)

result = source.aggAllBy(AggSpec.median(), "X")
```

Group `B` has an even number of rows, so its `Number` median is the average of the two middle values, 106.5.

In this example, `aggAllBy` uses [`AggSpec.percentile`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html#percentile(double)) to return the 99th [percentile](./AggPct.md) of each column. For the string columns `X` and `Y`, the percentile is taken in sort order. Because the call passes no key columns, the result has one row.

```groovy order=source,result
import io.deephaven.api.agg.spec.*

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "A", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    stringCol("Y", "M", "N", "M", "N", "N", "M", "O", "P", "N", "M", "N", "M", "N", "N", "M", "O", "P", "N"),
    intCol("Number", 55, 76, 55, 130, 230, 50, 76, 137, 214, 55, 76, 55, 130, 230, 50, 76, 137, 214),
)

result = source.aggAllBy(AggSpec.percentile(0.99))
```

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [Apply color formatting to columns](../../../how-to-guides/format-columns.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`intCol`](../create/intCol.md)
- [`aggBy`](./aggBy.md)
- [`AggFormula`](./AggFormula.md)
- [`AggMed`](./AggMed.md)
- [`AggPct`](./AggPct.md)
- [`AggWAvg`](./AggWAvg.md)
- [`AggWSum`](./AggWSum.md)
- [`Aggregation` Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html)
- [`AggSpec` Javadoc](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html)
- [`UnionObject` Javadoc](/core/javadoc/io/deephaven/api/object/UnionObject.html)
- [`aggAllBy` Javadoc](/core/javadoc/io/deephaven/api/TableOperations.html#aggAllBy(io.deephaven.api.agg.spec.AggSpec,java.lang.String...))
