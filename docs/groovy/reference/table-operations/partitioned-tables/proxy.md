---
title: proxy
---

`proxy` returns a [`PartitionedTable.Proxy`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.Proxy.html), which applies table operations to every constituent table of a [partitioned table](../../../how-to-guides/partitioned-tables.md). Constituent tables are the tables that a partitioned table holds.

A proxy has many of the same methods as a [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html). Each one runs the operation on every constituent and returns a new proxy, so calls can be chained. The [`target`](#proxy-accessors) method of a proxy returns the resulting partitioned table.

[`transform`](./transform.md) and [`partitionedTransform`](./partitionedTransform.md) can produce the same results as a proxy. A proxy is simpler because it does not need a function or an [execution context](../../../conceptual/execution-context.md). A transform gives more control, and can use operations that a proxy does not have.

## Syntax

```groovy syntax
proxy()
proxy(requireMatchingKeys, sanityCheckJoinOperations)
```

## Parameters

Both parameters apply to operations that combine this proxy with another proxy, such as a join. They have no effect when the other input is an ordinary table, or for some [`whereIn`](../filter/where-in.md) and [`whereNotIn`](../filter/where-not-in.md) calls. See [Join partitioned tables](#join-partitioned-tables). If refreshing data breaks a rule after the operation returns, the result table fails. Calling `proxy` with no arguments is the same as calling `proxy(true, false)`.

<ParamTable>
<Param name="requireMatchingKeys" type="boolean">

Whether both partitioned tables must have the same set of key values. When `true`, an operation throws an exception if a key value exists in only one of them. When `false`, constituents without a match are left out of the result.

</Param>
<Param name="sanityCheckJoinOperations" type="boolean">

Whether to check that each join key exists in only one constituent of each partitioned table. If a join key exists in more than one constituent, the operation throws an exception. The check also applies to [`whereIn`](../filter/where-in.md) and [`whereNotIn`](../filter/where-not-in.md). For [`aj`](../join/aj.md), [`raj`](../join/raj.md), and [`rangeJoin`](../join/range-join.md), it covers only the exact-match columns.

The check adds work and reduces parallelism. It can catch data errors that would otherwise produce [unexpected results](#join-partitioned-tables).

As of Deephaven Core 42.0, calling `proxy` with no arguments skips this check. Earlier versions run it by default.

</Param>
</ParamTable>

## Returns

A [`PartitionedTable.Proxy`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.Proxy.html).

## Join partitioned tables

Methods that take another table, such as joins, [`whereIn`](../filter/where-in.md), and [`snapshotWhen`](../snapshot/snapshot-when.md), accept either of the following:

- **An ordinary table**: The operation runs on each constituent with the whole table.
- **Another proxy**: The operation runs on each pair of constituents that have the same key values. The partitioned tables must have the same number of key columns, with matching data types. The parameters of the proxy that the method is called on control the checks.

[`whereIn`](../filter/where-in.md) and [`whereNotIn`](../filter/where-not-in.md) are an exception. When both inputs are proxies and every column to match is a key column that [`partitionBy`](../group-and-aggregate/partitionBy.md) or [`partitionedAggBy`](../group-and-aggregate/partitionedAggBy.md) created in both partitioned tables, these filters compare the key values of all constituents instead of working on pairs. The `requireMatchingKeys` and `sanityCheckJoinOperations` parameters have no effect on these calls. This exception does not apply after an operation that can change the key columns, such as [`aggBy`](../group-and-aggregate/aggBy.md).

> [!CAUTION]
> When an operation runs on pairs of constituents, rows in one pair never match rows in another. If a join or filter key appears in more than one constituent, the result can differ from the same operation on unpartitioned tables. This affects joins, [`whereIn`](../filter/where-in.md), and [`whereNotIn`](../filter/where-not-in.md). Partition both tables so that rows that should match have the same partition key values.
>
> When `sanityCheckJoinOperations` is `true`, the engine checks that a join key is in only one constituent of each input. It does not check that the key is in the matching constituent of the other input.

## Available methods

The following methods are available on a [`PartitionedTable.Proxy`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.Proxy.html). Each link goes to the page for the [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) version of the method. The proxy version takes the same parameters and returns a new proxy.

A [`where`](../filter/where.md) filter that uses only key columns can remove whole constituents from the result, instead of leaving them empty.

- [`absSumBy`](../group-and-aggregate/absSumBy.md)
- [`aggAllBy`](../group-and-aggregate/AggAllBy.md)
- [`aggBy`](../group-and-aggregate/aggBy.md)
- [`aj`](../join/aj.md)
- [`avgBy`](../group-and-aggregate/avgBy.md)
- [`countBy`](../group-and-aggregate/countBy.md)
- [`dropColumns`](../select/drop-columns.md)
- [`exactJoin`](../join/exact-join.md)
- [`firstBy`](../group-and-aggregate/firstBy.md)
- [`groupBy`](../group-and-aggregate/groupBy.md)
- [`head`](../filter/head.md)
- [`join`](../join/join.md)
- [`lastBy`](../group-and-aggregate/lastBy.md)
- [`lazyUpdate`](../select/lazy-update.md)
- [`maxBy`](../group-and-aggregate/maxBy.md)
- [`medianBy`](../group-and-aggregate/medianBy.md)
- [`minBy`](../group-and-aggregate/minBy.md)
- [`naturalJoin`](../join/natural-join.md)
- [`raj`](../join/raj.md)
- [`rangeJoin`](../join/range-join.md)
- [`reverse`](../sort/reverse.md)
- [`select`](../select/select.md)
- [`selectDistinct`](../select/select-distinct.md)
- [`slice`](../filter/slice.md)
- [`snapshot`](../snapshot/snapshot.md)
- [`snapshotWhen`](../snapshot/snapshot-when.md)
- [`sort`](../sort/sort.md)
- [`sortDescending`](../sort/sort-descending.md)
- [`stdBy`](../group-and-aggregate/stdBy.md)
- [`sumBy`](../group-and-aggregate/sumBy.md)
- [`tail`](../filter/tail.md)
- [`ungroup`](../group-and-aggregate/ungroup.md)
- [`update`](../select/update.md)
- [`updateBy`](../update-by-operations/updateBy.md)
- [`updateView`](../select/update-view.md)
- [`varBy`](../group-and-aggregate/varBy.md)
- [`view`](../select/view.md)
- [`wavgBy`](../group-and-aggregate/wavgBy.md)
- [`where`](../filter/where.md)
- [`whereIn`](../filter/where-in.md)
- [`whereNotIn`](../filter/where-not-in.md)
- [`wsumBy`](../group-and-aggregate/wsumBy.md)

## Proxy accessors

A [`PartitionedTable.Proxy`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.Proxy.html) also has the following methods:

- `target`: Returns the [`PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html) that the proxy applies to. For a proxy that an operation returned, this is the partitioned table of results.
- `requiresMatchingKeys`: Returns the value given for `requireMatchingKeys`.
- `sanityChecksJoins`: Returns the value given for `sanityCheckJoinOperations`.

## Examples

### Apply an operation to every constituent

The following example uses [`reverse`](../sort/reverse.md) through a proxy, then combines the constituents with [`merge`](./merge.md). For comparison, `result` reverses the whole `source` table.

```groovy order=resultFromProxy,result,source
source = emptyTable(10).update('Key = (i % 2 == 0) ? `X` : `Y`', 'Value = i')

partitionedTable = source.partitionBy('Key')

ptProxy = partitionedTable.proxy()

result = source.reverse()
proxyReversed = ptProxy.reverse()
resultFromProxy = proxyReversed.target().merge()
```

The two results differ. The proxy reverses the rows within each constituent, so `resultFromProxy` has all of the `X` rows before the `Y` rows.

### Join two proxies

The following example partitions two tables by `Key` and joins them with [`naturalJoin`](../join/natural-join.md). The join runs on each pair of constituents with the same `Key`.

```groovy order=result,left,right
left = emptyTable(6).update('Key = (i % 2 == 0) ? `X` : `Y`', 'Id = i')
right = emptyTable(6).update('Key = (i % 2 == 0) ? `X` : `Y`', 'Id = i', 'Value = i * 10')

leftProxy = left.partitionBy('Key').proxy()
rightProxy = right.partitionBy('Key').proxy()

joinedProxy = leftProxy.naturalJoin(rightProxy, 'Key, Id')

result = joinedProxy.target().merge()
```

## Related documentation

- [Execution Context](../../../conceptual/execution-context.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`emptyTable`](../create/emptyTable.md)
- [`merge`](./merge.md)
- [`partitionBy`](../group-and-aggregate/partitionBy.md)
- [`partitionedAggBy`](../group-and-aggregate/partitionedAggBy.md)
- [`partitionedTransform`](./partitionedTransform.md)
- [`transform`](./transform.md)
- [`absSumBy`](../group-and-aggregate/absSumBy.md)
- [`aggAllBy`](../group-and-aggregate/AggAllBy.md)
- [`aggBy`](../group-and-aggregate/aggBy.md)
- [`aj`](../join/aj.md)
- [`avgBy`](../group-and-aggregate/avgBy.md)
- [`countBy`](../group-and-aggregate/countBy.md)
- [`dropColumns`](../select/drop-columns.md)
- [`exactJoin`](../join/exact-join.md)
- [`firstBy`](../group-and-aggregate/firstBy.md)
- [`groupBy`](../group-and-aggregate/groupBy.md)
- [`head`](../filter/head.md)
- [`join`](../join/join.md)
- [`lastBy`](../group-and-aggregate/lastBy.md)
- [`lazyUpdate`](../select/lazy-update.md)
- [`maxBy`](../group-and-aggregate/maxBy.md)
- [`medianBy`](../group-and-aggregate/medianBy.md)
- [`minBy`](../group-and-aggregate/minBy.md)
- [`naturalJoin`](../join/natural-join.md)
- [`raj`](../join/raj.md)
- [`rangeJoin`](../join/range-join.md)
- [`reverse`](../sort/reverse.md)
- [`select`](../select/select.md)
- [`selectDistinct`](../select/select-distinct.md)
- [`slice`](../filter/slice.md)
- [`snapshot`](../snapshot/snapshot.md)
- [`snapshotWhen`](../snapshot/snapshot-when.md)
- [`sort`](../sort/sort.md)
- [`sortDescending`](../sort/sort-descending.md)
- [`stdBy`](../group-and-aggregate/stdBy.md)
- [`sumBy`](../group-and-aggregate/sumBy.md)
- [`tail`](../filter/tail.md)
- [`ungroup`](../group-and-aggregate/ungroup.md)
- [`update`](../select/update.md)
- [`updateBy`](../update-by-operations/updateBy.md)
- [`updateView`](../select/update-view.md)
- [`varBy`](../group-and-aggregate/varBy.md)
- [`view`](../select/view.md)
- [`wavgBy`](../group-and-aggregate/wavgBy.md)
- [`where`](../filter/where.md)
- [`whereIn`](../filter/where-in.md)
- [`whereNotIn`](../filter/where-not-in.md)
- [`wsumBy`](../group-and-aggregate/wsumBy.md)
- [`PartitionedTable.Proxy` Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.Proxy.html)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html#proxy(boolean,boolean))
