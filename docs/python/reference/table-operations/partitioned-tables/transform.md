---
title: transform
---

`transform` applies a function to every constituent table of a [partitioned table](../../../how-to-guides/partitioned-tables.md), and returns a new partitioned table of the results. Constituent tables are the tables that a partitioned table holds.

If the partitioned table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), changes to it propagate to the result.

To apply table operations to every constituent without writing a function, use [`proxy`](./proxy.md). To apply a function to pairs of constituents from two partitioned tables, use [`partitioned_transform`](./partitioned-transform.md).

## Syntax

```python syntax
transform(
    func: Callable[[Table], Table],
    dependencies: Sequence[Table | PartitionedTable] | None = None,
) -> PartitionedTable
```

## Parameters

<ParamTable>
<Param name="func" type="Callable[[Table], Table]">

A function that takes a [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) and returns a table.

The function must be stateless and safe for concurrent use. It must also return a valid result for an empty input table, because it is called once with an empty table to determine the columns of the result.

See [Execution context](#execution-context) for the requirements when `func` uses query strings.

</Param>
<Param name="dependencies" type="Sequence[Table | PartitionedTable] | None" optional>

Any other [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) tables or partitioned tables that `func` uses. During update processing, `func` is not applied to new or changed constituents until these are up to date. The default is `None`.

When the partitioned table is static and `func` returns a refreshing table, this parameter is required. Without it, `transform` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
</ParamTable>

## Returns

A new [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable) that contains the results of applying `func` to each constituent table. It has the same key columns as the original.

## Execution context

Some table operations need an [execution context](../../../conceptual/execution-context.md), such as [`update`](../select/update.md) and [`where`](../filter/where.md), which evaluate query strings. If `func` uses one of these operations without a usable context, `transform` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). If the error occurs on a constituent that is added later, the result table fails instead. Operations such as [`head`](../filter/head.md) and [`reverse`](../sort/reverse.md) do not need one.

The default context of a console session is not passed on to `func`. There are two ways to supply a context:

- Get the current context with [`get_exec_ctx`](/core/pydoc/code/deephaven.execution_context.html#deephaven.execution_context.get_exec_ctx), and open it inside `func`. The examples on this page do this.
- Create a context with [`make_user_exec_ctx`](/core/pydoc/code/deephaven.execution_context.html#deephaven.execution_context.make_user_exec_ctx), and call `transform` inside it. `func` then runs in that context.

## Examples

The following example adds a column to each constituent of a partitioned table with [`update`](../select/update.md). `add_one` opens the execution context `ctx` because `update` evaluates a query string. [`get_constituent`](./get-constituent.md) then returns the constituent whose key is `3`.

```python order=source,result_3
from deephaven.execution_context import get_exec_ctx
from deephaven import empty_table

source = empty_table(5).update(["IntCol = i", "StrCol = `value`"])
source_partitioned = source.partition_by(["IntCol"])

ctx = get_exec_ctx()


def add_one(t):
    with ctx:
        return t.update(["IntCol2 = IntCol + 1"])


result_partitioned = source_partitioned.transform(add_one)

result_3 = result_partitioned.get_constituent([3])
```

The following example adds a `Z` column to each constituent with [`update`](../select/update.md), then aggregates by `Sym` and `Z` with [`agg_by`](../group-and-aggregate/aggBy.md). [`get_constituent`](./get-constituent.md) then returns the constituent whose key is `A`.

```python order=source,result_a
from deephaven.execution_context import get_exec_ctx
from deephaven import empty_table
from deephaven import agg

source = empty_table(100).update(
    ["Sym = (i % 2 == 0) ? `A` : `B`", "X = i", "Y = i * 0.5"]
)

ctx = get_exec_ctx()


def apply_aggs(t):
    with ctx:
        return t.update(["Z = X % 5"]).agg_by(
            aggs=[agg.sum_(["SumX = X"]), agg.count_("Count"), agg.avg(["AvgY = Y"])],
            by=["Sym", "Z"],
        )


partitioned_source = source.partition_by(by=["Sym"])

partitioned_result = partitioned_source.transform(func=apply_aggs)

result_a = partitioned_result.get_constituent(["A"])
```

## Related documentation

- [Execution Context](../../../conceptual/execution-context.md)
- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`agg_by`](../group-and-aggregate/aggBy.md)
- [`agg.avg`](../group-and-aggregate/AggAvg.md)
- [`agg.count_`](../group-and-aggregate/AggCount.md)
- [`agg.sum_`](../group-and-aggregate/AggSum.md)
- [`empty_table`](../create/emptyTable.md)
- [`get_constituent`](./get-constituent.md)
- [`head`](../filter/head.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`partitioned_transform`](./partitioned-transform.md)
- [`proxy`](./proxy.md)
- [`reverse`](../sort/reverse.md)
- [`update`](../select/update.md)
- [`where`](../filter/where.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`execution_context` Pydoc](/core/pydoc/code/deephaven.execution_context.html)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.transform)
