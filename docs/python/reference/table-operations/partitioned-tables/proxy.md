---
title: proxy
---

`proxy` returns a [`PartitionedTableProxy`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTableProxy), which applies table operations to every constituent table of a [partitioned table](../../../how-to-guides/partitioned-tables.md). Constituent tables are the tables that a partitioned table holds.

A proxy has many of the same methods as a [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table). Each one runs the operation on every constituent and returns a new proxy, so calls can be chained. The [`target`](#properties) property of a proxy returns the resulting partitioned table.

[`transform`](./transform.md) and [`partitioned_transform`](./partitioned-transform.md) can produce the same results as a proxy. A proxy is simpler because it does not need a function or an [execution context](../../../conceptual/execution-context.md). A transform gives more control, and can use operations that a proxy does not have.

## Syntax

```python syntax
PartitionedTable.proxy(
    require_matching_keys: bool = True,
    sanity_check_joins: bool = False,
) -> PartitionedTableProxy
```

## Parameters

Both parameters apply to operations that combine this proxy with another proxy, such as a join. They have no effect when the other input is an ordinary table, or for some [`where_in`](../filter/where-in.md) and [`where_not_in`](../filter/where-not-in.md) calls. See [Join partitioned tables](#join-partitioned-tables). If refreshing data breaks a rule after the operation returns, the result table fails.

<ParamTable>
<Param name="require_matching_keys" type="bool" optional>

Whether both partitioned tables must have the same set of key values. The default is `True`, which raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if a key value exists in only one of them. When `False`, constituents without a match are left out of the result.

</Param>
<Param name="sanity_check_joins" type="bool" optional>

Whether to check that each join key exists in only one constituent of each partitioned table. If a join key exists in more than one constituent, the operation raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). The check also applies to [`where_in`](../filter/where-in.md) and [`where_not_in`](../filter/where-not-in.md). For [`aj`](../join/aj.md), [`raj`](../join/raj.md), and [`range_join`](../join/range-join.md), it covers only the exact-match columns. The default is `False`, which skips the check.

The check adds work and reduces parallelism. It can catch data errors that would otherwise produce [unexpected results](#join-partitioned-tables).

As of Deephaven Core 43.0, the default is `False`. Earlier versions default to `True`.

</Param>
</ParamTable>

## Returns

A [`PartitionedTableProxy`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTableProxy).

## Join partitioned tables

Methods that take another table, such as joins, [`where_in`](../filter/where-in.md), and [`snapshot_when`](../snapshot/snapshot-when.md), accept either of the following:

- **An ordinary table**: The operation runs on each constituent with the whole table.
- **Another proxy**: The operation runs on each pair of constituents that have the same key values. The partitioned tables must have the same number of key columns, with matching data types. The parameters of the proxy that the method is called on control the checks.

[`where_in`](../filter/where-in.md) and [`where_not_in`](../filter/where-not-in.md) are an exception. When both inputs are proxies and every column to match is a key column that [`partition_by`](../group-and-aggregate/partitionBy.md) or [`partitioned_agg_by`](../group-and-aggregate/partitionedAggBy.md) created in both partitioned tables, these filters compare the key values of all constituents instead of working on pairs. The `require_matching_keys` and `sanity_check_joins` parameters have no effect on these calls. This exception does not apply after an operation that can change the key columns, such as [`agg_by`](../group-and-aggregate/aggBy.md).

> [!CAUTION]
> When an operation runs on pairs of constituents, rows in one pair never match rows in another. If a join or filter key appears in more than one constituent, the result can differ from the same operation on unpartitioned tables. This affects joins, [`where_in`](../filter/where-in.md), and [`where_not_in`](../filter/where-not-in.md). Partition both tables so that rows that should match have the same partition key values.
>
> `sanity_check_joins=True` checks that a join key is in only one constituent of each input. It does not check that the key is in the matching constituent of the other input.

## Available methods

The following methods are available on a [`PartitionedTableProxy`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTableProxy). Each link goes to the page for the [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) version of the method. The proxy version takes the same parameters and returns a new proxy.

A [`where`](../filter/where.md) filter that uses only key columns can remove whole constituents from the result, instead of leaving them empty.

- [`abs_sum_by`](../group-and-aggregate/AbsSumBy.md)
- [`agg_all_by`](../group-and-aggregate/AggAllBy.md)
- [`agg_by`](../group-and-aggregate/aggBy.md)
- [`aj`](../join/aj.md)
- [`avg_by`](../group-and-aggregate/avgBy.md)
- [`count_by`](../group-and-aggregate/countBy.md)
- [`drop_columns`](../select/drop-columns.md)
- [`exact_join`](../join/exact-join.md)
- [`first_by`](../group-and-aggregate/firstBy.md)
- [`group_by`](../group-and-aggregate/groupBy.md)
- [`head`](../filter/head.md)
- [`join`](../join/join.md)
- [`last_by`](../group-and-aggregate/lastBy.md)
- [`lazy_update`](../select/lazy-update.md)
- [`max_by`](../group-and-aggregate/maxBy.md)
- [`median_by`](../group-and-aggregate/medianBy.md)
- [`min_by`](../group-and-aggregate/minBy.md)
- [`natural_join`](../join/natural-join.md)
- [`raj`](../join/raj.md)
- [`range_join`](../join/range-join.md)
- [`reverse`](../sort/reverse.md)
- [`select`](../select/select.md)
- [`select_distinct`](../select/select-distinct.md)
- [`slice`](../filter/slice.md)
- [`snapshot`](../snapshot/snapshot.md)
- [`snapshot_when`](../snapshot/snapshot-when.md)
- [`sort`](../sort/sort.md)
- [`sort_descending`](../sort/sort-descending.md)
- [`std_by`](../group-and-aggregate/stdBy.md)
- [`sum_by`](../group-and-aggregate/sumBy.md)
- [`tail`](../filter/tail.md)
- [`ungroup`](../group-and-aggregate/ungroup.md)
- [`update`](../select/update.md)
- [`update_by`](../update-by-operations/updateBy.md)
- [`update_view`](../select/update-view.md)
- [`var_by`](../group-and-aggregate/varBy.md)
- [`view`](../select/view.md)
- [`weighted_avg_by`](../group-and-aggregate/weighted-avg-by.md)
- [`weighted_sum_by`](../group-and-aggregate/weighted-sum-by.md)
- [`where`](../filter/where.md)
- [`where_in`](../filter/where-in.md)
- [`where_not_in`](../filter/where-not-in.md)

## Properties

A [`PartitionedTableProxy`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTableProxy) has the following properties:

- `target`: The [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable) that the proxy applies to. For a proxy that an operation returned, this is the partitioned table of results.
- `require_matching_keys`: The value given to `proxy`.
- `sanity_check_joins`: The value given to `proxy`.
- `is_refreshing`: Whether the partitioned table is refreshing. See [`is_refreshing`](./metadata-methods.md#is_refreshing).
- `update_graph`: The update graph of the partitioned table. See [`update_graph`](./metadata-methods.md#update_graph).

## Examples

### Apply an operation to every constituent

The following example uses [`reverse`](../sort/reverse.md) through a proxy, then combines the constituents with [`merge`](./partitioned-table-merge.md). For comparison, `result` reverses the whole `source` table.

```python order=result_from_proxy,result,source
from deephaven import empty_table

source = empty_table(10).update(["Key = (i % 2 == 0) ? `X` : `Y`", "Value = i"])
partitioned_table = source.partition_by(["Key"])

pt_proxy = partitioned_table.proxy()

result = source.reverse()
proxy_reversed = pt_proxy.reverse()
result_from_proxy = proxy_reversed.target.merge()
```

The two results differ. The proxy reverses the rows within each constituent, so `result_from_proxy` has all of the `X` rows before the `Y` rows.

### Join two proxies

The following example partitions two tables by `Key` and joins them with [`natural_join`](../join/natural-join.md). The join runs on each pair of constituents with the same `Key`.

```python order=result,left,right
from deephaven import empty_table

left = empty_table(6).update(["Key = (i % 2 == 0) ? `X` : `Y`", "Id = i"])
right = empty_table(6).update(
    ["Key = (i % 2 == 0) ? `X` : `Y`", "Id = i", "Value = i * 10"]
)

left_proxy = left.partition_by("Key").proxy()
right_proxy = right.partition_by("Key").proxy()

joined_proxy = left_proxy.natural_join(right_proxy, on=["Key", "Id"])

result = joined_proxy.target.merge()
```

## Related documentation

- [Execution Context](../../../conceptual/execution-context.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`empty_table`](../create/emptyTable.md)
- [`merge`](./partitioned-table-merge.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`partitioned_agg_by`](../group-and-aggregate/partitionedAggBy.md)
- [`partitioned_transform`](./partitioned-transform.md)
- [`PartitionedTable` metadata properties](./metadata-methods.md)
- [`transform`](./transform.md)
- [`abs_sum_by`](../group-and-aggregate/AbsSumBy.md)
- [`agg_all_by`](../group-and-aggregate/AggAllBy.md)
- [`agg_by`](../group-and-aggregate/aggBy.md)
- [`aj`](../join/aj.md)
- [`avg_by`](../group-and-aggregate/avgBy.md)
- [`count_by`](../group-and-aggregate/countBy.md)
- [`drop_columns`](../select/drop-columns.md)
- [`exact_join`](../join/exact-join.md)
- [`first_by`](../group-and-aggregate/firstBy.md)
- [`group_by`](../group-and-aggregate/groupBy.md)
- [`head`](../filter/head.md)
- [`join`](../join/join.md)
- [`last_by`](../group-and-aggregate/lastBy.md)
- [`lazy_update`](../select/lazy-update.md)
- [`max_by`](../group-and-aggregate/maxBy.md)
- [`median_by`](../group-and-aggregate/medianBy.md)
- [`min_by`](../group-and-aggregate/minBy.md)
- [`natural_join`](../join/natural-join.md)
- [`raj`](../join/raj.md)
- [`range_join`](../join/range-join.md)
- [`reverse`](../sort/reverse.md)
- [`select`](../select/select.md)
- [`select_distinct`](../select/select-distinct.md)
- [`slice`](../filter/slice.md)
- [`snapshot`](../snapshot/snapshot.md)
- [`snapshot_when`](../snapshot/snapshot-when.md)
- [`sort`](../sort/sort.md)
- [`sort_descending`](../sort/sort-descending.md)
- [`std_by`](../group-and-aggregate/stdBy.md)
- [`sum_by`](../group-and-aggregate/sumBy.md)
- [`tail`](../filter/tail.md)
- [`ungroup`](../group-and-aggregate/ungroup.md)
- [`update`](../select/update.md)
- [`update_by`](../update-by-operations/updateBy.md)
- [`update_view`](../select/update-view.md)
- [`var_by`](../group-and-aggregate/varBy.md)
- [`view`](../select/view.md)
- [`weighted_avg_by`](../group-and-aggregate/weighted-avg-by.md)
- [`weighted_sum_by`](../group-and-aggregate/weighted-sum-by.md)
- [`where`](../filter/where.md)
- [`where_in`](../filter/where-in.md)
- [`where_not_in`](../filter/where-not-in.md)
- [`PartitionedTableProxy` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTableProxy)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.proxy)
