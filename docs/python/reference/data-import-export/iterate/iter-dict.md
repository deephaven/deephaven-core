---
title: iter_dict
---

`iter_dict` returns a generator that reads one row at a time from a table into a dictionary. The dictionary maps each column name to that row's value. To get an array of values for each column instead, use [`iter_chunk_dict`](./iter-chunk-dict.md) or [`iter_chunk_tuple`](./iter-chunk-tuple.md).

When the table is [refreshing](../../../conceptual/table-types.md), the generator can lock the [update graph](../../../conceptual/dag.md#update-graph-cycles) so that every row comes from one consistent view of the table. See [Refreshing tables](#refreshing-tables).

## Syntax

```python syntax
iter_dict(cols: str | Sequence[str] | None = None, *, chunk_size: int = 2048) -> Generator[dict[str, Any], None, None]
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" Optional>

The columns to read. The default is `None`, which reads all columns. An empty list also reads all columns. A column name that is not in the table, or a name listed more than once, raises a `ValueError` when iteration starts.

</Param>
<Param name="chunk_size" type="int" Optional>

The number of rows Deephaven reads internally at a time. The default is 2048. This parameter is keyword-only. Use a positive value. A negative value raises a `ValueError` when iteration starts. A value of `0` makes iteration over a non-empty table run forever without returning a row. While that loop runs, no refreshing table on the same update graph can update if the generator or the calling code holds an update graph lock. See [Refreshing tables](#refreshing-tables).

</Param>
</ParamTable>

## Returns

A generator that yields, for each row, a dictionary that maps column names to the row's values. The keys are in the order of `cols`, or in the table's column order when `cols` is `None`. For how null values appear in the dictionary, see [Null values](../../../how-to-guides/iterate-table-data.md#null-values).

## Refreshing tables

When the table is [refreshing](../../../conceptual/table-types.md), the generator can acquire the [update graph](../../../conceptual/dag.md#update-graph-cycles)'s [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock). While the generator holds the lock, the [update graph](../../../conceptual/dag.md#update-graph-cycles) cannot start a new [update cycle](../../../conceptual/dag.md#update-graph-cycles), so every row comes from one consistent view of the table. No [refreshing table](../../../conceptual/table-types.md) on that [update graph](../../../conceptual/dag.md#update-graph-cycles) can update during that time, including tables you are not iterating over.

The generator decides whether to acquire the lock when code first requests a row, for example with the first `next` call or the first pass of a `for` loop. It decides on the thread that makes that request. It acquires the lock only when the table is [refreshing](../../../conceptual/table-types.md) and all of these conditions hold:

- The calling thread holds neither the [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock) nor the [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock) of the table's [update graph](../../../conceptual/dag.md#update-graph-cycles).
- The calling thread is not one the [update graph](../../../conceptual/dag.md#update-graph-cycles) uses to run [update cycles](../../../conceptual/dag.md#update-graph-cycles), such as the thread that runs a [table listener](../../../how-to-guides/table-listeners-python.md) callback.
- The calling thread is not [marked safe for serial table operations](../../../conceptual/query-engine/engine-locking.md#locking-from-python).
- [`auto_locking`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.auto_locking) is enabled, which is the default.

Code in a console command or an [Application Mode](../../app-mode/application-mode-config.md) startup script runs while holding the [update graph](../../../conceptual/dag.md#update-graph-cycles)'s [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock), so the generator does not acquire the [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock) there. No [refreshing table](../../../conceptual/table-types.md) can update until the command or script finishes, so the rows the generator reads come from one consistent view. The exception is a call that waits for an update, such as [`await_update`](../../table-operations/table-listeners/await-update.md), which releases the lock while it waits.

If you keep the generator and read more rows in a later console command, the table can update between the two commands, so those rows are not guaranteed to be consistent with the rows read earlier. To get consistent rows, read them all in one command. Close the generator if you do not need the remaining rows.

For how iteration behaves on a [refreshing table](../../../conceptual/table-types.md) in console code, on threads you start, and in table listeners, see [Iterate over refreshing tables](../../../how-to-guides/iterate-table-data.md#iterate-over-refreshing-tables).

## Close the generator

The generator releases its internal resources when it is exhausted, closed, or destroyed. This includes the [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock) described in [Refreshing tables](#refreshing-tables), if the generator acquired it. A `for` loop that runs to completion exhausts the generator, so you do not need to close it. Close the generator yourself in these cases:

- A variable holds the generator, and a loop over it exits early with `break`.
- Code reads only some rows without a `for` loop, for example with `next`.

To close it, call its `close` method, or release the last reference to it with `del` or by setting the variable to `None`. Close the generator, or release its last reference, on the same thread that first requested a row. The [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock) belongs to that thread, so closing the generator from a different thread does not release the lock, and no [refreshing table](../../../conceptual/table-types.md) on that [update graph](../../../conceptual/dag.md#update-graph-cycles) can update.

## When to use `iter_dict`

- Use `iter_dict` when code reads values by column name, or when a column name cannot be a named tuple field name, such as `_Price`. [`iter_tuple`](./iter-tuple.md#parameters) lists the names it rejects.
- Use [`iter_tuple`](./iter-tuple.md) for slightly faster row access by attribute or position.
- Use [`iter_chunk_dict`](./iter-chunk-dict.md) or [`iter_chunk_tuple`](./iter-chunk-tuple.md) to work with NumPy arrays and avoid per-row Python work.

## Examples

The following example iterates over a table and prints the value of each column in each row.

```python order=:log,source
from deephaven import empty_table

source = empty_table(6).update(
    ["X = randomInt(0, 10)", "Y = randomDouble(100, 200)", "Z = randomBool()"]
)

for row in source.iter_dict():
    x = row["X"]
    y = row["Y"]
    z = row["Z"]
    print(f"X: {x}\tY: {y}\tZ: {z}")
```

The following example iterates over a table and prints only the `X` and `Z` columns.

```python order=:log,source
from deephaven import empty_table

source = empty_table(6).update(
    ["X = randomInt(0, 10)", "Y = randomDouble(100, 200)", "Z = randomBool()"]
)

for row in source.iter_dict(cols=["X", "Z"]):
    x = row["X"]
    z = row["Z"]
    print(f"X: {x}\tZ: {z}")
```

The following example reads only the first row with `next`. Because the generator is not exhausted, the example closes it to release its resources.

```python order=:log,source
from deephaven import empty_table

source = empty_table(100).update("X = i")

rows = source.iter_dict()
first_row = next(rows)
print(first_row)

rows.close()
```

## Related documentation

- [Deephaven's live directed acyclic graph (DAG)](../../../conceptual/dag.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [Multithreading: Synchronization, locks, and snapshots](../../../conceptual/query-engine/engine-locking.md)
- [Table iterators](../../../how-to-guides/iterate-table-data.md)
- [Listen to ticking tables](../../../how-to-guides/table-listeners-python.md)
- [Application Mode configuration](../../app-mode/application-mode-config.md)
- [`await_update`](../../table-operations/table-listeners/await-update.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`iter_chunk_dict`](./iter-chunk-dict.md)
- [`iter_chunk_tuple`](./iter-chunk-tuple.md)
- [`iter_tuple`](./iter-tuple.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [`update`](../../table-operations/select/update.md)
- [`iter_dict` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.iter_dict)
- [`auto_locking` Pydoc](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.auto_locking)
