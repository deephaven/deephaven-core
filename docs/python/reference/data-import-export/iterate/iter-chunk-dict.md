---
title: iter_chunk_dict
---

`iter_chunk_dict` returns a generator that reads a chunk of rows at a time from a table into a dictionary. The dictionary is a map of column names to NumPy arrays of values.

On a [refreshing](../../../conceptual/table-types.md) table, the generator can lock the [update graph](../../../conceptual/dag.md#update-graph-cycles) while it iterates. See [Refreshing tables](#refreshing-tables).

## Syntax

```python syntax
iter_chunk_dict(cols: str | Sequence[str] | None = None, chunk_size: int = 2048) -> Generator[dict[str, np.ndarray], None, None]
```

## Parameters

<ParamTable>
<Param name="cols" type="str | Sequence[str] | None" Optional>

The columns to read. The default, `None`, reads all columns.

</Param>
<Param name="chunk_size" type="int" Optional>

The number of rows to read at a time. The default is `2048`. Use a value greater than `0`:

- A negative value raises a `ValueError` when iteration starts.
- A value of `0` raises no error, but on a table with rows, the generator yields empty chunks without end.

</Param>
</ParamTable>

## Returns

A generator that yields one dictionary per chunk of rows. Each dictionary maps column names to NumPy arrays that hold the chunk's values for those columns.

## Null values

How the generator reads a [null](../../query-language/types/nulls.md) depends on the column type:

- In a primitive column, a null reads as that type's Deephaven null value, such as `-2147483648` for `int`.
- In an [`Instant`](../../query-language/types/date-time.md) column, a null reads as `NaT`.
- In a `Boolean` or [`String`](../../query-language/types/strings.md) column, a null raises an error.
- In any other object column, a null reads as `None`.

A null in a `Boolean` or [`String`](../../query-language/types/strings.md) column raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError), because NumPy `bool` and `str` arrays have no null value. The generator checks each chunk as it reads it, so the error comes from the chunk that holds the null, after the generator has yielded the chunks before it. To avoid the error, filter out the nulls with [`where`](../../table-operations/filter/where.md) first. To keep those rows, use [`iter_dict`](./iter-dict.md), which returns `None` for a null.

To turn the Deephaven null values in a primitive column into `NaN`, use [`dh_null_to_nan`](../../numpy/dh-null-to-nan.md):

- For a floating-point array, it returns a copy of the array with the null values replaced by `NaN`.
- For an integer or `char` array, pass `type_promotion=True`, and it returns a `float64` copy of the array. Without `type_promotion=True`, it raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

## Refreshing tables

When the table is [refreshing](../../../conceptual/table-types.md), the generator acquires the [update graph](../../../conceptual/dag.md#update-graph-cycles)'s [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock) when the first chunk is requested. It holds the lock until it is exhausted, closed, or garbage collected, including while the loop body runs between chunks. While the generator holds the lock:

- Every chunk comes from the same [update cycle](../../../conceptual/dag.md#update-graph-cycles), so the chunks give one consistent view of the table.
- The [update graph](../../../conceptual/dag.md#update-graph-cycles) cannot start a new update cycle, so none of its tables refresh, including the one the generator reads.

The generator does not acquire the lock when:

- The current thread already holds the shared or exclusive lock of the table's [update graph](../../../conceptual/dag.md#update-graph-cycles). Code run in the Deephaven console or in an Application Mode script holds the [exclusive lock](../../../conceptual/query-engine/engine-locking.md#exclusive-lock).
- The current thread is one the [update graph](../../../conceptual/dag.md#update-graph-cycles) uses to run update cycles, such as the thread that runs a [table listener](../../../how-to-guides/table-listeners-python.md) callback.
- The current thread is [marked safe for serial table operations](../../../conceptual/query-engine/engine-locking.md#locking-from-python), so the [update graph](../../../conceptual/dag.md#update-graph-cycles) lets it run table operations without a lock.
- [`auto_locking`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.auto_locking) is disabled. It is enabled by default.

When the generator does not acquire the lock, the chunks are consistent only while the current thread keeps holding its own lock:

- Code run in the console holds the exclusive lock only until the command finishes. A generator that a later command advances with `next` can read chunks from different update cycles.
- In a table listener callback, the table the listener listens to and the tables it registers as dependencies have finished updating for the current cycle, but other refreshing tables may not have.
- On a thread marked safe for serial table operations, or with [`auto_locking`](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.auto_locking) disabled, the generator holds no lock, so an update cycle can run between chunks and the chunks can come from different update cycles.

See [Iterate over refreshing tables](../../../how-to-guides/iterate-table-data.md#iterate-over-refreshing-tables) for details.

> [!IMPORTANT]
> While it iterates, the generator holds Java memory that it uses to read chunks. On a [refreshing](../../../conceptual/table-types.md) table, it can also hold the [update graph](../../../conceptual/dag.md#update-graph-cycles)'s [shared lock](../../../conceptual/query-engine/engine-locking.md#shared-lock). The generator releases both when a `for` loop over it runs to completion, or when the generator is closed or garbage collected.
>
> Close the generator explicitly when the code:
>
> - Stores it in a variable and leaves the loop early, for example with `break` or an exception.
> - Consumes it with `next` instead of a `for` loop.
>
> To close it, call its `close` method, or release the last reference to it with `del` or by setting it to `None`.

## Errors

The generator raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when it reads a [null](../../query-language/types/nulls.md) in a `Boolean` or [`String`](../../query-language/types/strings.md) column. See [Null values](#null-values).

The generator raises a `ValueError` when iteration starts and:

- `cols` names a column that is not in the table.
- `cols` names the same column more than once.
- `chunk_size` is negative.

## When to use

Use `iter_chunk_dict` to process a table's values in Python as NumPy arrays, one chunk of rows at a time, with each column looked up by name. To process one row at a time with scalar values, use [`iter_dict`](./iter-dict.md). To access each chunk's columns as named-tuple fields or unpack them in the `for` loop, use [`iter_chunk_tuple`](./iter-chunk-tuple.md).

## Examples

The following example iterates over all columns in a table in chunks of two rows and prints each column's values for each chunk.

```python order=:log,source
from deephaven import empty_table

source = empty_table(6).update(["X = randomInt(0, 10)", "Y = randomDouble(100, 200)"])

for chunk in source.iter_chunk_dict(chunk_size=2):
    x = chunk["X"]
    y = chunk["Y"]
    print(f"Column X: {x}")
    print(f"Column Y: {y}")
```

The following example iterates over two of the table's three columns, `X` and `Z`, using the default chunk size. Because the table has six rows, the generator yields one chunk.

```python order=:log,source
from deephaven import empty_table

source = empty_table(6).update(
    ["X = randomInt(0, 10)", "Y = randomDouble(100, 200)", "Z = randomBool()"]
)

for chunk in source.iter_chunk_dict(cols=["X", "Z"]):
    x = chunk["X"]
    z = chunk["Z"]
    print(f"Column X: {x}")
    print(f"Column Z: {z}")
```

The following example reads only the first chunk with `next`, so it closes the generator itself.

```python order=:log,source
from deephaven import empty_table

source = empty_table(10).update("X = i")

chunks = source.iter_chunk_dict(chunk_size=4)
first_chunk = next(chunks)
print(first_chunk)

# The generator is not exhausted, so close it to release its resources
chunks.close()
```

## Related documentation

- [Deephaven's live directed acyclic graph (DAG)](../../../conceptual/dag.md)
- [Deephaven's table types](../../../conceptual/table-types.md)
- [Multithreading: Synchronization, locks, and snapshots](../../../conceptual/query-engine/engine-locking.md)
- [Listen to ticking tables](../../../how-to-guides/table-listeners-python.md)
- [Table iterators](../../../how-to-guides/iterate-table-data.md)
- [date-time](../../query-language/types/date-time.md)
- [`dh_null_to_nan`](../../numpy/dh-null-to-nan.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`iter_chunk_tuple`](./iter-chunk-tuple.md)
- [`iter_dict`](./iter-dict.md)
- [`iter_tuple`](./iter-tuple.md)
- [Math functions](../../query-language/query-library/auto-imported/math.md)
- [Nulls](../../query-language/types/nulls.md)
- [Strings](../../query-language/types/strings.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [`auto_locking` Pydoc](/core/pydoc/code/deephaven.update_graph.html#deephaven.update_graph.auto_locking)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
- [`dh_null_to_nan` Pydoc](/core/pydoc/code/deephaven.jcompat.html#deephaven.jcompat.dh_null_to_nan)
- [`iter_chunk_dict` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.iter_chunk_dict)
