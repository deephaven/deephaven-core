---
title: partitioned_transform
---

`partitioned_transform` applies a function to pairs of constituent tables from two [partitioned tables](../../../how-to-guides/partitioned-tables.md), and returns a new partitioned table of the results. Constituent tables are the tables that a partitioned table holds. The function is typically a join.

Constituents are paired when they have the same key values. A constituent with no match in the other partitioned table is left out of the result.

If either partitioned table is [refreshing](../../../conceptual/table-types.md#standard-streaming-tables), changes to it propagate to the result.

To apply a function to the constituents of one partitioned table, use [`transform`](./transform.md). To join two partitioned tables without writing a function, use [`proxy`](./proxy.md).

> [!CAUTION]
> Each pair of constituents is processed on its own, so rows in one pair never match rows in another. For example, suppose both tables are partitioned by column `A` and `func` joins on column `B`. Rows with the same `B` value are not matched if their `A` values differ. Partition both tables so that rows that should match have the same key values.

## Syntax

```python syntax
partitioned_transform(
    other: PartitionedTable,
    func: Callable[[Table, Table], Table],
    dependencies: Sequence[Table | PartitionedTable] | None = None,
) -> PartitionedTable
```

## Parameters

<ParamTable>
<Param name="other" type="PartitionedTable">

The other [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable). It must have the same number of key columns as this partitioned table, with matching data types. If both have the same key column names, the columns are matched by name. Otherwise, they are matched by position.

</Param>
<Param name="func" type="Callable[[Table, Table], Table]">

A function that takes two [`Table`](/core/pydoc/code/deephaven.table.html#deephaven.table.Table) objects and returns a table. The first argument is a constituent of this partitioned table, and the second is the matching constituent of `other`.

The function must be stateless and safe for concurrent use. It must also return a valid result for empty input tables, because it is called once with empty tables to determine the columns of the result.

See [Execution context](#execution-context) for the requirements when `func` uses query strings.

</Param>
<Param name="dependencies" type="Sequence[Table | PartitionedTable] | None" optional>

Any other [refreshing](../../../conceptual/table-types.md#standard-streaming-tables) tables or partitioned tables that `func` uses. During update processing, `func` is not applied to new or changed constituents until these are up to date. The default is `None`.

When both partitioned tables are static and `func` returns a refreshing table, this parameter is required. Without it, `partitioned_transform` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

</Param>
</ParamTable>

## Returns

A new [`PartitionedTable`](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable) that contains the results of applying `func` to each pair of constituent tables. It has the key columns of this partitioned table.

## Execution context

Some table operations need an [execution context](../../../conceptual/execution-context.md), such as [`update`](../select/update.md) and [`where`](../filter/where.md), which evaluate query strings. If `func` uses one of these operations without a usable context, `partitioned_transform` raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). If the error occurs on a constituent that is added later, the result table fails instead. Operations such as [`head`](../filter/head.md) and [`reverse`](../sort/reverse.md) do not need one.

The default context of a console session is not passed on to `func`. There are two ways to supply a context:

- Get the current context with [`get_exec_ctx`](/core/pydoc/code/deephaven.execution_context.html#deephaven.execution_context.get_exec_ctx), and open it inside `func`. The join examples on this page do this.
- Create a context with [`make_user_exec_ctx`](/core/pydoc/code/deephaven.execution_context.html#deephaven.execution_context.make_user_exec_ctx), and call `partitioned_transform` inside it. `func` then runs in that context.

## Examples

### Basic example

The following example shows how the constituents are passed to `func`. `transformer` receives one constituent from `pt1` and one from `pt2`, and returns the first. This example is not practical. It only shows that the function takes two tables and returns one. [`merge`](./partitioned-table-merge.md) then combines the constituents of `pt3` into a single table.

```python order=result,t1,t2
from deephaven import empty_table

t1 = empty_table(10).update(["X = i % 2", "Y = i * 10"])
t2 = empty_table(10).update(["X = i % 2", "Z = i * 100"])

pt1 = t1.partition_by("X")
pt2 = t2.partition_by("X")


def transformer(left, right):
    return left


pt3 = pt1.partitioned_transform(other=pt2, func=transformer)

result = pt3.merge()
```

### Join two partitioned tables

The following example uses the same tables as the [previous example](#basic-example). This time, `transformer` joins each pair of constituents with [`join`](../join/join.md).

```python order=result,t1,t2
from deephaven.execution_context import get_exec_ctx
from deephaven import empty_table

t1 = empty_table(10).update(["X = i % 2", "Y = i * 10"])
t2 = empty_table(10).update(["X = i % 2", "Z = i * 100"])

pt1 = t1.partition_by("X")
pt2 = t2.partition_by("X")

ctx = get_exec_ctx()


def transformer(left, right):
    with ctx:
        return left.join(right, "X")


pt3 = pt1.partitioned_transform(other=pt2, func=transformer)

result = pt3.merge()
```

### Inexact join

The following example partitions a `trades` table and a `quotes` table by `Ticker`. `pt_asof_join` performs an [`aj`](../join/aj.md) on each pair of constituents to find the most recent quote at the time of each trade. The first trade happens before any quote for its ticker, so its quote columns are null.

```python order=result,trades,quotes
from deephaven import new_table
from deephaven.column import string_col, int_col, double_col, datetime_col
from deephaven.execution_context import get_exec_ctx

trades = new_table(
    [
        string_col("Ticker", ["AAPL", "AAPL", "AAPL", "IBM", "IBM"]),
        datetime_col(
            "Timestamp",
            [
                "2021-04-05T09:10:00 ET",
                "2021-04-05T09:31:00 ET",
                "2021-04-05T16:00:00 ET",
                "2021-04-05T16:00:00 ET",
                "2021-04-05T16:30:00 ET",
            ],
        ),
        double_col("Price", [2.5, 3.7, 3.0, 100.50, 110]),
        int_col("Size", [52, 14, 73, 11, 6]),
    ]
)

quotes = new_table(
    [
        string_col("Ticker", ["AAPL", "AAPL", "IBM", "IBM", "IBM"]),
        datetime_col(
            "Timestamp",
            [
                "2021-04-05T09:11:00 ET",
                "2021-04-05T09:30:00 ET",
                "2021-04-05T16:00:00 ET",
                "2021-04-05T16:30:00 ET",
                "2021-04-05T17:00:00 ET",
            ],
        ),
        double_col("Bid", [2.5, 3.4, 97, 102, 108]),
        int_col("BidSize", [10, 20, 5, 13, 23]),
        double_col("Ask", [2.5, 3.4, 105, 110, 111]),
        int_col("AskSize", [83, 33, 47, 15, 5]),
    ]
)

pt_trades = trades.partition_by("Ticker")
pt_quotes = quotes.partition_by("Ticker")

ctx = get_exec_ctx()


def pt_asof_join(trades_constituent, quotes_constituent):
    with ctx:
        return trades_constituent.aj(quotes_constituent, ["Ticker", "Timestamp"])


pt_new = pt_trades.partitioned_transform(other=pt_quotes, func=pt_asof_join)

result = pt_new.merge()
```

## Related documentation

- [Execution Context](../../../conceptual/execution-context.md)
- [Table types](../../../conceptual/table-types.md)
- [Create and use partitioned tables](../../../how-to-guides/partitioned-tables.md)
- [`aj`](../join/aj.md)
- [`datetime_col`](../create/dateTimeCol.md)
- [`double_col`](../create/doubleCol.md)
- [`empty_table`](../create/emptyTable.md)
- [`head`](../filter/head.md)
- [`int_col`](../create/intCol.md)
- [`join`](../join/join.md)
- [`merge`](./partitioned-table-merge.md)
- [`new_table`](../create/newTable.md)
- [`partition_by`](../group-and-aggregate/partitionBy.md)
- [`proxy`](./proxy.md)
- [`reverse`](../sort/reverse.md)
- [`string_col`](../create/stringCol.md)
- [`transform`](./transform.md)
- [`update`](../select/update.md)
- [`where`](../filter/where.md)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`execution_context` Pydoc](/core/pydoc/code/deephaven.execution_context.html)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.PartitionedTable.partitioned_transform)
