---
title: iter_tuple
---

`iter_tuple` returns a generator that reads one row at a time from a table into a named tuple. The named tuple's field names are the column names, and its values are that row's column values. To get an array of values for each column instead, use [`iter_chunk_tuple`](./iter-chunk-tuple.md) or [`iter_chunk_dict`](./iter-chunk-dict.md).

When the table is [refreshing](../../../conceptual/table-types.md), the generator can lock the [update graph](../../../conceptual/dag.md#update-graph-cycles) so that every row comes from one consistent view of the table. See [Refreshing tables](#refreshing-tables).

## Syntax

```python syntax
iter_tuple(cols: str | Sequence[str] | None = None, *, tuple_name: str = "Deephaven", chunk_size: int = 2048) -> Generator[tuple[Any, ...], None, None]
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" Optional>

The columns to read. The default is `None`, which reads all columns. An empty list also reads all columns. `iter_tuple` raises a `ValueError` in these cases:

- A column name is not in the table. The error is raised when iteration starts.
- A column name is listed more than once. The error is raised when `iter_tuple` is called, before iteration starts.
- A column name starts with an underscore, is a Python keyword, or contains a character that Python does not allow in identifiers, such as `$`. The column names become the named tuple's field names, and such a name cannot be a field name. The error is raised immediately. This also applies when `cols` is `None` and the table has such a column.

To read a table whose column names cannot be field names, use [`iter_dict`](./iter-dict.md).

</Param>
<Param name="tuple_name" type="str" Optional>

The name of the named tuple. This parameter is keyword-only. The default is `"Deephaven"`. If the name is not a valid Python identifier, or is a Python keyword, `iter_tuple` raises a `ValueError` immediately.

</Param>
<Param name="chunk_size" type="int" Optional>

The number of rows the engine reads from the table in each internal batch. This parameter is keyword-only. The default is 2048. Use a positive value. A negative value raises a `ValueError` when iteration starts. A value of `0` makes the generator loop forever on a non-empty table without yielding a row. While that loop runs, no refreshing table on the same update graph can update if the generator or the calling code holds an update graph lock. See [Refreshing tables](#refreshing-tables).

</Param>
</ParamTable>

## Returns

A generator that yields one named tuple per table row. Each field is named after a column and holds that row's value. The fields are in the order of `cols`, or in the table's column order when `cols` is `None`. See [Column order and unpacking](../../../how-to-guides/iterate-table-data.md#column-order-and-unpacking). [Null values](../../../how-to-guides/iterate-table-data.md#null-values) describes how null values appear in the named tuple.

## Refreshing tables

When the table is [refreshing](../../../conceptual/table-types.md), the generator can acquire the [update graph](../../../conceptual/dag.md#update-graph-cycles)'s [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock). While the generator holds the lock, the update graph cannot start a new [update cycle](../../../conceptual/dag.md#update-graph-cycles), so every row comes from one consistent view of the table. No refreshing table on that update graph can update until the lock is released, including tables the generator is not iterating over.

The generator decides whether to acquire the lock when code first requests a row, for example with the first `next` call or the first pass of a `for` loop. It decides on the thread that makes that request. It acquires the lock only when all of these conditions hold:

- The calling thread holds neither the [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock) nor the [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock) of the table's [update graph](../../../conceptual/dag.md#update-graph-cycles).
- The calling thread is not one the [update graph](../../../conceptual/dag.md#update-graph-cycles) uses to run [update cycles](../../../conceptual/dag.md#update-graph-cycles), such as the thread that runs a [table listener](../../../how-to-guides/table-listeners-python.md) callback.
- The calling thread is not [marked safe for serial table operations](../../../conceptual/query-engine/engine-locking.md#locking-from-python).
- [`auto_locking`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.auto_locking) is enabled, which is the default.

Code in a console command or an [Application Mode](../../app-mode/application-mode-config.md) startup script runs while holding the [update graph](../../../conceptual/dag.md#update-graph-cycles)'s [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock), so the generator does not acquire the [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock) there. No [refreshing table](../../../conceptual/table-types.md) can update until the command or script finishes, so the rows the generator reads come from one consistent view. The exception is a call that waits for an update, such as [`await_update`](../../table-operations/table-listeners/await-update.md), which releases the lock while it waits.

If you keep the generator and read more rows in a later console command, the table can update between the two commands, so those rows are not guaranteed to be consistent with the rows read earlier. To get consistent rows, read them all in one command. Close the generator if you do not need the remaining rows.

For how iteration behaves on a [refreshing table](../../../conceptual/table-types.md) in console code, on threads you start, and in table listeners, see [Iterate over refreshing tables](../../../how-to-guides/iterate-table-data.md#iterate-over-refreshing-tables).

## Close the generator

The generator releases its internal resources when it is exhausted, closed, or destroyed. If it acquired the [update graph](../../../conceptual/dag.md#update-graph-cycles)'s [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock), it releases the lock at the same time. [Refreshing tables](#refreshing-tables) explains when the generator acquires the lock. A `for` loop that runs to completion, such as `for row in source.iter_tuple():`, exhausts the generator, so it releases its resources and any lock automatically. Close the generator explicitly in either of these cases:

- A variable holds the generator, and a loop leaves early with `break`.
- Code reads only some rows without a `for` loop, for example with `next`.

To close it, call its `close` method, or release the last reference to it with `del` or by setting the variable to `None`. Close the generator, or release its last reference, on the same thread that first requested a row. The [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock) belongs to that thread, so closing the generator from a different thread does not release the lock, and no [refreshing table](../../../conceptual/table-types.md) on that [update graph](../../../conceptual/dag.md#update-graph-cycles) can update.

## Examples

The following example iterates over a table and prints the values of each row.

```python order=:log,source
from deephaven import empty_table

source = empty_table(6).update(["X = randomInt(0, 10)", "Y = randomDouble(100, 200)"])

for row in source.iter_tuple():
    x = row.X
    y = row.Y
    print(f"X: {x}\tY: {y}")
```

The following example iterates over only two of three columns from a table.

```python order=:log,source
from deephaven import empty_table

source = empty_table(6).update(
    ["X = randomInt(0, 10)", "Y = randomDouble(100, 200)", "Z = randomBool()"]
)

for row in source.iter_tuple(cols=["X", "Z"]):
    x = row.X
    z = row.Z
    print(f"X: {x}\tZ: {z}")
```

The following example unpacks the values of two of three columns in the `for` statement itself. The example lists `Z` before `Y`, the reverse of their order in the table. Because the fields follow the order of `cols`, `z` receives the `Z` values and `y` receives the `Y` values.

```python order=:log,source
from deephaven import empty_table

source = empty_table(10).update(
    ["X = randomInt(0, 10)", "Y = randomBool()", "Z = randomDouble(0, 100)"]
)

for z, y in source.iter_tuple(["Z", "Y"]):
    print(f"Z: {z}\tY: {y}")
```

The following example sets `tuple_name` to `"my_tuple"`. Printing a row shows the tuple's name followed by its fields.

```python order=:log,source
from deephaven import empty_table

source = empty_table(6).update(["X = randomInt(0, 10)", "Y = randomDouble(100, 200)"])

for row in source.iter_tuple(tuple_name="my_tuple"):
    print(row)
```

The following example reads only the first row with `next`. Because the generator is not exhausted, the example closes it to release its resources.

```python order=:log,source
from deephaven import empty_table

source = empty_table(100).update("X = i")

rows = source.iter_tuple()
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
- [`iter_dict`](./iter-dict.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [`update`](../../table-operations/select/update.md)
- [`iter_tuple` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.iter_tuple)
- [`auto_locking` Pydoc](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.auto_locking)
