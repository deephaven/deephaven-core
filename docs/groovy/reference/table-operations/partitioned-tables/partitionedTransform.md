---
title: partitionedTransform
---

`partitionedTransform` applies a function to pairs of constituent tables from two [partitioned tables](../../../how-to-guides/partitioned-tables.md), and returns a new partitioned table of the results. Constituent tables are the tables that a partitioned table holds. The function is typically a join.

Constituents are paired when they have the same key values. A constituent with no match in the other partitioned table is left out of the result.

If either partitioned table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), changes to it propagate to the result.

To apply a function to the constituents of one partitioned table, use [`transform`](./transform.md). To join two partitioned tables without writing a function, use [`proxy`](./proxy.md).

> [!CAUTION]
> Each pair of constituents is processed on its own, so rows in one pair never match rows in another. For example, suppose both tables are partitioned by column `A` and `transformer` joins on column `B`. Rows with the same `B` value are not matched if their `A` values differ. Partition both tables so that rows that should match have the same key values.

## Syntax

```groovy syntax
partitionedTransform(other, transformer, dependencies...)
partitionedTransform(other, executionContext, transformer, expectRefreshingResults, dependencies...)
```

## Parameters

<ParamTable>
<Param name="other" type="PartitionedTable">

The other [`PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html). It must have the same number of key columns as this partitioned table, with matching data types. If both have the same key column names, the columns are matched by name. Otherwise, they are matched by position.

</Param>
<Param name="executionContext" type="ExecutionContext">

The [`ExecutionContext`](../../../conceptual/execution-context.md) in which to run `transformer`. Used only by the second overload. If `null`, no context is opened for `transformer`. See [Execution context](#execution-context).

</Param>
<Param name="transformer" type="BinaryOperator<Table>">

A function, such as a closure, that takes two [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) objects and returns a table. The first argument is a constituent of this partitioned table, and the second is the matching constituent of `other`.

The function must be stateless and safe for concurrent use. It must also return a valid result for empty input tables, because it is called once with empty tables to determine the columns of the result.

</Param>
<Param name="expectRefreshingResults" type="boolean">

Whether `transformer` can return [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) tables. Used only by the second overload. The first overload uses `true` when either partitioned table is refreshing, and `false` otherwise.

Set this to `true` if both partitioned tables are static but `transformer` can return a refreshing table. If this is `false` in that case, and no `dependencies` are given, `partitionedTransform` throws an exception. When this is `true`, the underlying [`table`](./table.md) of the result is always refreshing.

</Param>
<Param name="dependencies" type="NotificationQueue.Dependency...">

Any other [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) tables that `transformer` uses. For a partitioned table, pass its underlying [`table`](./table.md), such as `otherPartitionedTable.table()`. During update processing, `transformer` is not applied to new or changed constituents until these are up to date.

</Param>
</ParamTable>

## Returns

A new [`PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html) that contains the results of applying `transformer` to each pair of constituent tables. It has the key columns of this partitioned table.

## Execution context

Some table operations need an [execution context](../../../conceptual/execution-context.md), such as [`update`](../select/update.md) and [`where`](../filter/where.md), which evaluate query strings. If `transformer` uses one of these operations without a usable context, `partitionedTransform` throws an exception. If the error occurs on a constituent that is added later, the result table fails instead. Operations such as [`head`](../filter/head.md) and [`reverse`](../sort/reverse.md) do not need one.

The first overload runs `transformer` in the context that is current when `partitionedTransform` is called, unless that context is systemic, which means that the system supplied it. The default context of a console session is systemic, so it is not passed on to `transformer`. There are three ways to supply a context:

- Get the current context with [`ExecutionContext.getContext`](/core/javadoc/io/deephaven/engine/context/ExecutionContext.html#getContext()), and open it inside `transformer`. The join examples on this page do this.
- Create a context with [`ExecutionContext.makeExecutionContext(false)`](/core/javadoc/io/deephaven/engine/context/ExecutionContext.html#makeExecutionContext(boolean)), and call `partitionedTransform` while it is open. `transformer` then runs in that context.
- Pass a context to the second overload.

## Examples

### Basic example

The following example shows how the constituents are passed to `transformer`, which receives one constituent from `pt1` and one from `pt2`, and returns the first. This example is not practical. It only shows that the function takes two tables and returns one. [`merge`](./merge.md) then combines the constituents of `pt3` into a single table.

```groovy order=result,t1,t2
t1 = emptyTable(10).update('X = i % 2', 'Y = i * 10')
t2 = emptyTable(10).update('X = i % 2', 'Z = i * 100')

pt1 = t1.partitionBy('X')
pt2 = t2.partitionBy('X')

transformer = { left, right -> left }

pt3 = pt1.partitionedTransform(pt2, transformer)

result = pt3.merge()
```

### Join two partitioned tables

The following example uses the same tables as the [previous example](#basic-example). This time, `transformer` joins each pair of constituents with [`join`](../join/join.md).

```groovy order=result,t1,t2
import io.deephaven.engine.context.ExecutionContext
import io.deephaven.util.SafeCloseable

t1 = emptyTable(10).update('X = i % 2', 'Y = i * 10')
t2 = emptyTable(10).update('X = i % 2', 'Z = i * 100')

pt1 = t1.partitionBy('X')
pt2 = t2.partitionBy('X')

defaultCtx = ExecutionContext.getContext()

transformer = { left, right ->
    try (SafeCloseable ignored = defaultCtx.open()) {
        return left.join(right, 'X')
    }
}

pt3 = pt1.partitionedTransform(pt2, transformer)

result = pt3.merge()
```

### Inexact join

The following example partitions a `trades` table and a `quotes` table by `Ticker`. `ptAsOfJoin` performs an [`aj`](../join/aj.md) on each pair of constituents to find the most recent quote at the time of each trade. The first trade happens before any quote for its ticker, so its quote columns are null.

```groovy order=result,trades,quotes
import io.deephaven.engine.context.ExecutionContext
import io.deephaven.util.SafeCloseable

trades = newTable(
    stringCol('Ticker', 'AAPL', 'AAPL', 'AAPL', 'IBM', 'IBM'),
    instantCol('Timestamp',
        parseInstant('2021-04-05T09:10:00 ET'), parseInstant('2021-04-05T09:31:00 ET'),
        parseInstant('2021-04-05T16:00:00 ET'), parseInstant('2021-04-05T16:00:00 ET'),
        parseInstant('2021-04-05T16:30:00 ET')),
    doubleCol('Price', 2.5, 3.7, 3.0, 100.50, 110),
    intCol('Size', 52, 14, 73, 11, 6)
)

quotes = newTable(
    stringCol('Ticker', 'AAPL', 'AAPL', 'IBM', 'IBM', 'IBM'),
    instantCol('Timestamp',
        parseInstant('2021-04-05T09:11:00 ET'), parseInstant('2021-04-05T09:30:00 ET'),
        parseInstant('2021-04-05T16:00:00 ET'), parseInstant('2021-04-05T16:30:00 ET'),
        parseInstant('2021-04-05T17:00:00 ET')),
    doubleCol('Bid', 2.5, 3.4, 97, 102, 108),
    intCol('BidSize', 10, 20, 5, 13, 23),
    doubleCol('Ask', 2.5, 3.4, 105, 110, 111),
    intCol('AskSize', 83, 33, 47, 15, 5)
)

ptTrades = trades.partitionBy('Ticker')
ptQuotes = quotes.partitionBy('Ticker')

defaultCtx = ExecutionContext.getContext()

ptAsOfJoin = { tradesConstituent, quotesConstituent ->
    try (SafeCloseable ignored = defaultCtx.open()) {
        return tradesConstituent.aj(quotesConstituent, 'Ticker, Timestamp')
    }
}

pt3 = ptTrades.partitionedTransform(ptQuotes, ptAsOfJoin)

result = pt3.merge()
```

## Related documentation

- [Execution Context](../../../conceptual/execution-context.md)
- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`aj`](../join/aj.md)
- [`doubleCol`](../create/doubleCol.md)
- [`emptyTable`](../create/emptyTable.md)
- [`head`](../filter/head.md)
- [`instantCol`](../create/instantCol.md)
- [`intCol`](../create/intCol.md)
- [`join`](../join/join.md)
- [`merge`](./merge.md)
- [`newTable`](../create/newTable.md)
- [`parseInstant`](../../time/datetime/parseInstant.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`proxy`](./proxy.md)
- [`reverse`](../sort/reverse.md)
- [`stringCol`](../create/stringCol.md)
- [`table`](./table.md)
- [`transform`](./transform.md)
- [`update`](../select/update.md)
- [`where`](../filter/where.md)
- [`ExecutionContext` Javadoc](/core/javadoc/io/deephaven/engine/context/ExecutionContext.html)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#partitionedTransform(io.deephaven.engine.table.PartitionedTable,java.util.function.BinaryOperator,io.deephaven.engine.updategraph.NotificationQueue.Dependency...))
