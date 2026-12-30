---
title: Selectable
---

A [`Selectable`](/core/pydoc/code/deephaven.table.html#deephaven.table.Selectable) is a column definition: a formula such as `NewColumn = ExistingColumn * 2`, optionally with concurrency controls attached. [`select`](../../table-operations/select/select.md) and [`update`](../../table-operations/select/update.md) accept it in place of a [formula string](../../../how-to-guides/formulas.md). [`view`](../../table-operations/select/view.md), [`update_view`](../../table-operations/select/update-view.md), and [`lazy_update`](../../table-operations/select/lazy-update.md) accept formula strings only.

## When to use a Selectable

Most formulas need no `Selectable` object. A [formula string](../../../how-to-guides/formulas.md) is enough unless the formula depends on row order, changes state that is not thread-safe, or must wait for another column's side effects. In those cases, create a `Selectable` and add the control that fits:

- [`with_serial`](./ConcurrencyControl.md#with_serial): the column never runs concurrently with itself, and it evaluates its rows one at a time in row set order. [On a ticking table](./ConcurrencyControl.md#with_serial), each update processes modified rows before added rows. Use it for an unsynchronized counter or for file writes.
- [Barriers](./Barrier.md): one column finishes before another starts. A Barrier does not stop a column's own rows from running in [parallel](../../../conceptual/query-engine/parallelization.md).

When one column writes shared state that another reads, declare a Barrier on the writer and respect it on the reader. Also mark the writer serial unless its updates are thread-safe.

## Create a Selectable

[`Selectable.parse`](/core/pydoc/code/deephaven.table.html#deephaven.table.Selectable.parse) takes the same `"ColumnName = expression"` string that [`select`](../../table-operations/select/select.md) and [`update`](../../table-operations/select/update.md) accept.

```python order=source,result
from deephaven.table import Selectable
from deephaven import empty_table

source = empty_table(5).update("ExistingColumn = i")

col = Selectable.parse("NewColumn = ExistingColumn * 2")
result = source.update(col)
```

## Methods

A `Selectable` inherits three methods from [`ConcurrencyControl`](./ConcurrencyControl.md).

### `with_serial`

[`with_serial`](./ConcurrencyControl.md#with_serial) returns a serial `Selectable`. Without it, Deephaven can split the rows of a large column across cores. [Parallel processing with `select` and `update`](../../../conceptual/query-table-configuration.md#parallel-processing-with-select-and-update) describes when. A formula that calls Python has its rows split across cores only on a [free-threaded Python build](../../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading), but independent columns can still run at the same time on any build.

The following example shows the syntax. A 10-row table is too small to be split, so the output would be the same without [`with_serial`](./ConcurrencyControl.md#with_serial).

```python order=result
from deephaven.table import Selectable
from deephaven import empty_table

counter = 0


def get_next_id() -> int:
    global counter
    counter += 1
    return counter


col = Selectable.parse("ID = get_next_id()").with_serial()
result = empty_table(10).update(col)
```

### `with_declared_barriers` and `with_respected_barriers`

A [Barrier](./Barrier.md) is an object shared between columns. Create one like this:

```python syntax
from deephaven.concurrency_control import Barrier

barrier = Barrier()
```

[`with_declared_barriers`](./ConcurrencyControl.md#with_declared_barriers) marks the column that goes first, and [`with_respected_barriers`](./ConcurrencyControl.md#with_respected_barriers) marks a column that waits for it. One column declares a given Barrier, and any number can respect it. All of them belong to the same [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md) call, with the declaring column first. For complete examples, see [Barrier](./Barrier.md).

## Table operations that accept a Selectable

- [`select`](../../table-operations/select/select.md) and [`update`](../../table-operations/select/update.md) accept `Selectable` objects, so all three concurrency methods apply.
- [`view`](../../table-operations/select/view.md), [`update_view`](../../table-operations/select/update-view.md), and [`lazy_update`](../../table-operations/select/lazy-update.md) accept formula strings only, so none of the methods apply to their columns.

## Related documentation

- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Query table configuration](../../../conceptual/query-table-configuration.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [ConcurrencyControl](./ConcurrencyControl.md)
- [Barrier](./Barrier.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`select`](../../table-operations/select/select.md)
- [`update`](../../table-operations/select/update.md)
- [`view`](../../table-operations/select/view.md)
- [`update_view`](../../table-operations/select/update-view.md)
- [`lazy_update`](../../table-operations/select/lazy-update.md)
- [Selectable Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Selectable)
