---
title: AggCount
---

`AggCount` returns an aggregation that computes the number of rows in each group. Pass the aggregation to [`aggBy`](./aggBy.md), which counts the rows separately for each [aggregation group](../../../conceptual/aggregations.md#what-is-an-aggregation): the set of rows that share the same values in the key columns you pass to it. When you pass no key columns, the whole table is one group.

## Syntax

```groovy syntax
AggCount(resultColumn)
```

## Parameters

<ParamTable>
<Param name="resultColumn" type="String">

The name of the output column that contains the number of rows in each group. The column has type `long`.

</Param>
</ParamTable>

## Returns

An aggregation that computes the number of rows in each group. On a refreshing table, the counts update as rows are added to or removed from each group. On a [blink table](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables), the result covers every row received since the operation started.

## When to use `AggCount`

Use `AggCount` when you need row counts alongside [other aggregations](../../../how-to-guides/combined-aggregations.md) in a single [`aggBy`](./aggBy.md) call. When the count is the only result you need, [`countBy`](./countBy.md) produces the same per-group count without building an aggregation list. `AggCount` also works as one of the aggregations passed to [`rollup`](../create/rollup.md).

[`aggAllBy`](./AggAllBy.md) takes an [`AggSpec`](/core/javadoc/io/deephaven/api/agg/spec/AggSpec.html) rather than an aggregation, and no `AggSpec` counts rows, so pass `AggCount` to [`aggBy`](./aggBy.md) instead.

## Examples

In this example, `AggCount` adds a `Count` column with the number of rows in each `X` group, and [`AggAvg`](./AggAvg.md) adds an `AvgNum` column with the average of `Number`. [`aggBy`](./aggBy.md) applies both aggregations.

```groovy order=source,result
import static io.deephaven.api.agg.Aggregation.AggCount
import static io.deephaven.api.agg.Aggregation.AggAvg

source = newTable(
    stringCol("X", "A", "B", "A", "C", "B", "A", "B", "B", "C"),
    intCol("Number", 55, 76, 20, 130, 230, 50, 73, 137, 214),
)

result = source.aggBy([AggCount("Count"), AggAvg("AvgNum = Number")], "X")
```

The `result` table has one row per `X` value: `A` has a `Count` of 3, `B` has 4, and `C` has 2.

## Related documentation

- [Aggregations in Deephaven](../../../conceptual/aggregations.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [How to create static tables](../../../how-to-guides/new-and-empty-table.md)
- [How to create multiple summary statistics for groups](../../../how-to-guides/combined-aggregations.md)
- [`aggAllBy`](./AggAllBy.md)
- [`aggBy`](./aggBy.md)
- [`AggAvg`](./AggAvg.md)
- [`countBy`](./countBy.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`rollup`](../create/rollup.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/api/agg/Aggregation.html#AggCount(java.lang.String))
