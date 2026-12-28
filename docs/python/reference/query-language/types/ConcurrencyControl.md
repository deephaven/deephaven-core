---
title: ConcurrencyControl
---

Deephaven runs column formulas and filters in [parallel](../../../conceptual/query-engine/parallelization.md) when there is enough work. [`ConcurrencyControl`](/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.ConcurrencyControl) lets you restrict that. [`Selectable`](./Selectable.md) and [`Filter`](./Filter.md) both implement it, so both have [`with_serial`](#with_serial), [`with_declared_barriers`](#with_declared_barriers), and [`with_respected_barriers`](#with_respected_barriers).

This page uses _expression_ to mean either one.

## Methods

### `with_serial`

A serial expression has two guarantees:

- It never runs concurrently with itself.
- It evaluates its rows one at a time, in row set order (ascending row key).

Without it, a column or filter that calls Python is split across cores only on a [free-threaded Python build](../../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading).

This formula takes the next value from a shared counter for each row, so the IDs follow row order:

```python order=result
from deephaven.table import Selectable
from deephaven import empty_table

counter = 0


def get_and_increment_counter() -> int:
    global counter
    ret = counter
    counter += 1
    return ret


# Force serial execution - never concurrent, rows processed in row set order
col = Selectable.parse("ID = get_and_increment_counter()").with_serial()
result = empty_table(10).update(col)
```

Serial evaluation protects:

- State used only by this expression.
- State shared with other [filters](./Filter.md) in the same [`where`](../../table-operations/filter/where.md) call, because no other filter in that call is reordered across it, except a filter on [partitioning columns](../../table-operations/filter/where.md#filter-on-partitioning-columns).

It does not protect:

- State shared with other [selectables](./Selectable.md) in the same [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md) call. [Barriers](./Barrier.md) order those expressions.
- State shared with another table's [formulas](../../../how-to-guides/formulas.md). [Barriers](./Barrier.md) cannot order across tables, so that shared code must be thread-safe, meaning concurrent calls cannot corrupt it.

A serial [filter](./Filter.md) checks only the rows that earlier filters keep. Later filters cannot run ahead of it to remove rows, so it can check more rows than a non-serial filter would. It also gives up some engine optimizations.

> [!NOTE]
> Not running concurrently is not the same as running in row set order. The engine can evaluate a non-serial expression out of row set order even when it does not run that expression concurrently.

### `with_declared_barriers`

The expression that declares a [Barrier](./Barrier.md) goes first. It finishes all of its rows before any expression that respects the same [Barrier](./Barrier.md) starts.

```python syntax
from deephaven.concurrency_control import Barrier
from deephaven.table import Selectable

barrier = Barrier()
col = Selectable.parse("A = some_function()").with_declared_barriers(barrier)
```

A declared [Barrier](./Barrier.md) has these constraints:

- Only one expression declares a given [Barrier](./Barrier.md).
- The declaring and respecting expressions belong to the same [`select`](../../table-operations/select/select.md), [`update`](../../table-operations/select/update.md), or [`where`](../../table-operations/filter/where.md) call.
- A constant-valued [`Selectable`](./Selectable.md) cannot declare or respect a [Barrier](./Barrier.md). A [`Filter`](./Filter.md) has no such restriction.

See [Barrier](./Barrier.md) for the full constraints and a complete worked example.

### `with_respected_barriers`

The expression that respects a [Barrier](./Barrier.md) waits for the expression that declares it.

```python syntax
from deephaven.concurrency_control import Barrier
from deephaven.table import Selectable

barrier = Barrier()
col = Selectable.parse("B = some_function()").with_respected_barriers(barrier)
```

A respected [Barrier](./Barrier.md) has these rules:

- Several expressions can respect the same [Barrier](./Barrier.md), and one expression can respect several [Barriers](./Barrier.md).
- A respecting expression comes after the declaring expression, in left-to-right order within the same call. The engine raises an error otherwise.

See [Barrier](./Barrier.md) for the full constraints and a complete worked example, including how to coordinate more than two expressions.

## `with_serial` versus Barriers

[`with_serial`](#with_serial) orders the rows within one expression. A [Barrier](./Barrier.md) orders one expression against another, and each expression can still run in parallel.

A column that references another column's result needs no [Barrier](./Barrier.md) for that ordering. The engine evaluates the referenced column first as an ordinary data dependency.

[Selectables](./Selectable.md) that share state usually need both. [Filters](./Filter.md) need only [`with_serial`](#with_serial), because a serial filter also keeps its place among the other filters.

## Selectable versus Filter

The methods behave differently on the two types:

|                                                                              | [`Selectable`](./Selectable.md)                                                                                                               | [`Filter`](./Filter.md)                                                                                                                                                                                                                                          |
| ---------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Table operations                                                             | [`select`](../../table-operations/select/select.md) and [`update`](../../table-operations/select/update.md)                                   | [`where`](../../table-operations/filter/where.md)                                                                                                                                                                                                                |
| Effect of [`with_serial`](#with_serial) on other expressions                 | By default, none. Two independent [selectables](./Selectable.md) can still run at the same time unless a [Barrier](./Barrier.md) orders them. | A serial filter keeps its position: no other filter in the same [`where`](../../table-operations/filter/where.md) call is reordered across it, except a filter on [partitioning columns](../../table-operations/filter/where.md#filter-on-partitioning-columns). |
| Constant-valued expression declaring or respecting a [Barrier](./Barrier.md) | Not allowed.                                                                                                                                  | Allowed.                                                                                                                                                                                                                                                         |

By default, Deephaven adds no ordering between [selectables](./Selectable.md). Setting [`QueryTable.serialSelectImplicitBarriers`](../../../conceptual/query-table-configuration.md#stateless-by-default) to `true` makes each serial column wait for the earlier ones. See [Implicit Barriers](../../../conceptual/query-engine/parallelization.md#implicit-barriers).

## Related documentation

- [Selectable](./Selectable.md)
- [Filter](./Filter.md)
- [Barrier](./Barrier.md)
- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Query table configuration](../../../conceptual/query-table-configuration.md)
- [`select`](../../table-operations/select/select.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [ConcurrencyControl Pydoc](/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.ConcurrencyControl)
