---
title: transform
---

`transform` applies a function to every constituent table of a [partitioned table](../../../how-to-guides/partitioned-tables.md), and returns a new partitioned table of the results. Constituent tables are the tables that a partitioned table holds.

If the partitioned table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), changes to it propagate to the result.

To apply table operations to every constituent without writing a function, use [`proxy`](./proxy.md). To apply a function to pairs of constituents from two partitioned tables, use [`partitionedTransform`](./partitionedTransform.md).

## Syntax

```groovy syntax
transform(transformer, dependencies...)
transform(executionContext, transformer, expectRefreshingResults, dependencies...)
```

## Parameters

<ParamTable>
<Param name="executionContext" type="ExecutionContext">

The [`ExecutionContext`](../../../conceptual/execution-context.md) in which to run `transformer`. Used only by the second overload. If `null`, no context is opened for `transformer`. See [Execution context](#execution-context).

</Param>
<Param name="transformer" type="UnaryOperator<Table>">

A function, such as a closure, that takes a [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) and returns a table.

The function must be stateless and safe for concurrent use. It must also return a valid result for an empty input table, because it is called once with an empty table to determine the columns of the result.

</Param>
<Param name="expectRefreshingResults" type="boolean">

Whether `transformer` can return [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) tables. Used only by the second overload. The first overload uses `true` when the partitioned table is refreshing, and `false` otherwise.

Set this to `true` if the partitioned table is static but `transformer` can return a refreshing table. If this is `false` in that case, and no `dependencies` are given, `transform` throws an exception. When this is `true`, the underlying [`table`](./table.md) of the result is always refreshing.

</Param>
<Param name="dependencies" type="NotificationQueue.Dependency...">

Any other [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) tables that `transformer` uses. For a partitioned table, pass its underlying [`table`](./table.md), such as `otherPartitionedTable.table()`. During update processing, `transformer` is not applied to new or changed constituents until these are up to date.

</Param>
</ParamTable>

## Returns

A new [`PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html) that contains the results of applying `transformer` to each constituent table. It has the same key columns as the original.

## Execution context

Some table operations need an [execution context](../../../conceptual/execution-context.md), such as [`update`](../select/update.md) and [`where`](../filter/where.md), which evaluate query strings. If `transformer` uses one of these operations without a usable context, `transform` throws an exception. If the error occurs on a constituent that is added later, the result table fails instead. Operations such as [`head`](../filter/head.md) and [`reverse`](../sort/reverse.md) do not need one.

The first overload runs `transformer` in the context that is current when `transform` is called, unless that context is systemic, which means that the system supplied it. The default context of a console session is systemic, so it is not passed on to `transformer`. There are three ways to supply a context:

- Get the current context with [`ExecutionContext.getContext`](/core/javadoc/io/deephaven/engine/context/ExecutionContext.html#getContext()), and open it inside `transformer`. The first two examples on this page do this.
- Create a context with [`ExecutionContext.makeExecutionContext(false)`](/core/javadoc/io/deephaven/engine/context/ExecutionContext.html#makeExecutionContext(boolean)), and call `transform` while it is open. `transformer` then runs in that context.
- Pass a context to the second overload.

## Examples

The following example adds a column to each constituent of a partitioned table with [`update`](../select/update.md). `addOne` opens the session's execution context because `update` evaluates a query string. [`constituentFor`](./constituentFor.md) then returns the constituent whose key is `3`.

```groovy order=source,result3
import io.deephaven.engine.context.ExecutionContext
import io.deephaven.util.SafeCloseable

source = emptyTable(5).update('IntCol = i', 'StrCol = `value`')
sourcePartitioned = source.partitionBy('IntCol')

defaultCtx = ExecutionContext.getContext()

addOne = { t ->
    try (SafeCloseable ignored = defaultCtx.open()) {
        return t.update('IntCol2 = IntCol + 1')
    }
}

resultPartitioned = sourcePartitioned.transform(addOne)

result3 = resultPartitioned.constituentFor(3)
```

The following example adds a `Z` column to each constituent with [`update`](../select/update.md), then aggregates by `Sym` and `Z` with [`aggBy`](../group-and-aggregate/aggBy.md). [`constituentFor`](./constituentFor.md) then returns the constituent whose key is `A`.

```groovy order=source,resultA
import static io.deephaven.api.agg.Aggregation.AggAvg
import static io.deephaven.api.agg.Aggregation.AggCount
import static io.deephaven.api.agg.Aggregation.AggSum
import io.deephaven.engine.context.ExecutionContext
import io.deephaven.util.SafeCloseable

source = emptyTable(100).update('Sym = (i % 2 == 0) ? `A` : `B`', 'X = i', 'Y = i * 0.5')

defaultCtx = ExecutionContext.getContext()

applyAggs = { t ->
    try (SafeCloseable ignored = defaultCtx.open()) {
        return t.update('Z = X % 5').aggBy([AggSum('SumX = X'), AggCount('Count'), AggAvg('AvgY = Y')], 'Sym', 'Z')
    }
}

partitionedSource = source.partitionBy('Sym')
partitionedResult = partitionedSource.transform(applyAggs)
resultA = partitionedResult.constituentFor('A')
```

The following example applies the same aggregations with the second overload. It passes the session's execution context to `transform`, so the closure does not open a context itself. The source table is static and the aggregations do not return refreshing tables, so `expectRefreshingResults` is `false`.

```groovy order=source,resultB
import static io.deephaven.api.agg.Aggregation.AggAvg
import static io.deephaven.api.agg.Aggregation.AggCount
import static io.deephaven.api.agg.Aggregation.AggSum
import io.deephaven.engine.context.ExecutionContext

source = emptyTable(100).update('Sym = (i % 2 == 0) ? `A` : `B`', 'X = i', 'Y = i * 0.5')

defaultCtx = ExecutionContext.getContext()

applyAggs = { t ->
    t.update('Z = X % 5').aggBy([AggSum('SumX = X'), AggCount('Count'), AggAvg('AvgY = Y')], 'Sym', 'Z')
}

partitionedSource = source.partitionBy('Sym')
partitionedResult = partitionedSource.transform(defaultCtx, applyAggs, false)
resultB = partitionedResult.constituentFor('B')
```

## Related documentation

- [Execution Context](../../../conceptual/execution-context.md)
- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`AggAvg`](../group-and-aggregate/AggAvg.md)
- [`aggBy`](../group-and-aggregate/aggBy.md)
- [`AggCount`](../group-and-aggregate/AggCount.md)
- [`AggSum`](../group-and-aggregate/AggSum.md)
- [`constituentFor`](./constituentFor.md)
- [`emptyTable`](../create/emptyTable.md)
- [`head`](../filter/head.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`partitionedTransform`](./partitionedTransform.md)
- [`proxy`](./proxy.md)
- [`reverse`](../sort/reverse.md)
- [`table`](./table.md)
- [`update`](../select/update.md)
- [`where`](../filter/where.md)
- [`ExecutionContext` Javadoc](/core/javadoc/io/deephaven/engine/context/ExecutionContext.html)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#transform(java.util.function.UnaryOperator,io.deephaven.engine.updategraph.NotificationQueue.Dependency...))
