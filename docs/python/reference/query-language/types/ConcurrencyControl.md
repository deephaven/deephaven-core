---
title: ConcurrencyControl
---

By default, Deephaven assumes a formula or filter is safe to run in [parallel](../../../conceptual/query-engine/parallelization.md). If yours changes shared state or depends on row order, that can give wrong results. [`ConcurrencyControl`](/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.ConcurrencyControl) provides three methods to control this: [`with_serial`](#with_serial), [`with_declared_barriers`](#with_declared_barriers), and [`with_respected_barriers`](#with_respected_barriers). [`Selectable`](./Selectable.md) and [`Filter`](./Filter.md) both implement it, and this page calls either one an _expression_.

## Methods

### `with_serial`

A serial expression has two guarantees:

- It never runs concurrently with itself.
- It evaluates its rows one at a time, in row set order (ascending row key).

On a ticking table, a serial column does not keep row set order across a whole update. In each update cycle, [`select`](../../table-operations/select/select.md) and [`update`](../../table-operations/select/update.md) process the modified rows first and then the added rows, each group in row set order. A serial [`Filter`](./Filter.md) processes both groups together, in row set order.

Only [`with_serial`](#with_serial) guarantees row set order. On a non-free-threaded Python build, Deephaven already runs a Python-backed column or filter on one core at a time, but that does not guarantee row order. See [Python formulas and free-threading](../../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading).

The following formula updates a shared counter, so it is marked serial. Ten rows are too few to split across cores, so the example shows the syntax rather than a difference in output.

```python order=result
from deephaven.table import Selectable
from deephaven import empty_table

counter = 0


def get_and_increment_counter() -> int:
    global counter
    ret = counter
    counter += 1
    return ret


# The counter requires serial execution
col = Selectable.parse("ID = get_and_increment_counter()").with_serial()
result = empty_table(10).update(col)
```

A serial [`Filter`](./Filter.md) has a cost. Later filters cannot run first to remove rows, so the serial filter can check more rows. It also cannot be split across cores, use [predicate pushdown](../../../how-to-guides/predicate-pushdown.md), or skip [partitions](../../../how-to-guides/predicate-pushdown.md#filter-on-partitioning-columns).

### `with_declared_barriers`

A [Barrier](./Barrier.md) is an object shared between expressions to order them. The expression that declares it finishes all of its rows before any expression that respects it starts.

### `with_respected_barriers`

The expression that respects a [Barrier](./Barrier.md) waits for the expression that declares it. Pass the same object to both, in the same table operation:

```python syntax
from deephaven.concurrency_control import Barrier
from deephaven.table import Selectable

barrier = Barrier()
first = Selectable.parse("A = some_function()").with_declared_barriers(barrier)
second = Selectable.parse("B = other_function()").with_respected_barriers(barrier)
result = source.update([first, second])
```

Every [Barrier](./Barrier.md) follows these rules:

- One expression declares it. Any number of expressions can respect it, and one expression can respect several Barriers.
- The declaring and respecting expressions are arguments of the same [`select`](../../table-operations/select/select.md), [`update`](../../table-operations/select/update.md), or [`where`](../../table-operations/filter/where.md) call.
- The declaring expression comes first, left to right. Otherwise the call raises an error.
- A constant-valued [`Selectable`](./Selectable.md) cannot declare or respect a Barrier. A [`Filter`](./Filter.md) has no such restriction.

For complete examples, see [Barrier](./Barrier.md).

## `with_serial` versus Barriers

The two controls order different things:

- [`with_serial`](#with_serial) orders the rows inside one expression.
- A [Barrier](./Barrier.md) makes one expression finish before another starts. The rows inside each can still be split across cores.

A column that reads another column needs neither for that ordering. Deephaven computes the referenced column first.

When one column writes state that another reads, use a [Barrier](./Barrier.md). Also mark the writer serial unless its updates are thread-safe. Filters in one [`where`](../../table-operations/filter/where.md) call run one at a time, but Deephaven can reorder them and split each across cores. Use a [Barrier](./Barrier.md) to fix the order of two filters. Mark a filter serial when its rows must be processed in order or no filter may move across it.

A serial column does not wait for other serial columns unless [implicit Barriers](../../../conceptual/query-engine/parallelization.md#implicit-barriers) are on. [`QueryTable.serialSelectImplicitBarriers`](../../../conceptual/query-table-configuration.md#stateless-by-default) controls implicit Barriers. It defaults to the opposite of [`QueryTable.statelessSelectByDefault`](../../../conceptual/query-table-configuration.md#stateless-by-default), so they are off unless that property is `false`.

## Related documentation

- [Run stateful formulas and filters safely](../../../how-to-guides/performance/run-stateful-queries-safely.md)
- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Query table configuration](../../../conceptual/query-table-configuration.md)
- [Formulas](../../../how-to-guides/formulas.md)
- [Predicate pushdown](../../../how-to-guides/predicate-pushdown.md)
- [Selectable](./Selectable.md)
- [Filter](./Filter.md)
- [Barrier](./Barrier.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`select`](../../table-operations/select/select.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [ConcurrencyControl Pydoc](/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.ConcurrencyControl)
