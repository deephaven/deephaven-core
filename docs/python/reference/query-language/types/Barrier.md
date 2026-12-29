---
title: Barrier
---

A Barrier is an object that makes one expression finish before another starts. The two expressions are either column calculations ([`Selectable`](./Selectable.md)) in the same [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md), or filters ([`Filter`](./Filter.md)) in the same [`where`](../../table-operations/filter/where.md). The expression that **declares** the Barrier runs first. Each expression that **respects** it waits.

## Why use a Barrier?

Most queries need no Barrier. When one column uses another column's result, Deephaven already computes them in order.

Deephaven cannot see a dependency that goes through something outside the table, such as a cache that one column fills and another reads. It can run those two columns at the same time. Declare a Barrier on the column that fills the cache, and respect it on the column that reads it. The [example below](#example-what-a-barrier-changes) shows the difference.

## Create a Barrier

Create a Barrier with its constructor:

```python syntax
from deephaven.concurrency_control import Barrier

barrier = Barrier()
```

Create one for each ordering constraint. A Barrier has exactly one declaring expression, so one object cannot order two independent pairs.

## Use a Barrier

This page calls a [`Selectable`](./Selectable.md) or a [`Filter`](./Filter.md) an _expression_. Both implement [`ConcurrencyControl`](./ConcurrencyControl.md), which provides two methods:

- [`with_declared_barriers`](./ConcurrencyControl.md#with_declared_barriers): this expression goes first.
- [`with_respected_barriers`](./ConcurrencyControl.md#with_respected_barriers): this expression waits until the expressions that declare these Barriers finish.

Use a `Selectable` with [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md), and a `Filter` with [`where`](../../table-operations/filter/where.md).

### Example: what a Barrier changes

Column `A` counts the rows it processes in a shared counter, and column `B` reads the counter. `B` is correct only after `A` has processed every row, so `A` declares a Barrier and `B` respects it.

Deephaven can compute `A` and `B` at the same time, and it can split `A` across threads when more than one is available. A table of 6,000,000 rows is above the default [`QueryTable.minimumParallelSelectRows`](../../../conceptual/query-table-configuration.md#parallel-processing-with-select-and-update) of 4,194,304. The counter is an `AtomicInteger` from Java, which is safe to update from several threads and behaves the same on every Python build.

```python order=result
import jpy
from deephaven import empty_table, agg
from deephaven.concurrency_control import Barrier
from deephaven.table import Selectable

AtomicInteger = jpy.get_type("java.util.concurrent.atomic.AtomicInteger")

counter = AtomicInteger(0)
barrier = Barrier()

# Column A counts the rows it processes and declares the Barrier
col_a = Selectable.parse("A = counter.incrementAndGet()").with_declared_barriers(
    barrier
)

# Column B reads the counter, so it waits until A has processed every row
col_b = Selectable.parse("B = counter.get()").with_respected_barriers(barrier)

result = (
    empty_table(6_000_000)
    .update([col_a, col_b])
    .agg_by([agg.min_("MinB = B"), agg.max_("MaxB = B")])
)
```

With the Barrier, every row of `B` holds `6000000`, so `MinB` and `MaxB` are equal.

Without the two Barrier calls, `A` and `B` are independent, so `B` can read the counter while `A` is still counting. `MinB` and `MaxB` can then differ, and the values change with hardware and scheduling.

### Example: coordinate two filters

[`Filter`](./Filter.md) objects use Barriers in [`where`](../../table-operations/filter/where.md) in the same way. In this example, `filter_a` counts the rows it examines, and `filter_b` keeps rows only when the count has reached 10.

This example shows only the syntax: for this small in-memory table, the result is the same without the Barrier. With other data sources, Deephaven can move a later filter ahead of an earlier one, for example through [predicate pushdown](../../../how-to-guides/predicate-pushdown.md). The Barrier keeps `filter_b` after `filter_a`.

```python order=result
import jpy
from deephaven import empty_table
from deephaven.concurrency_control import Barrier
from deephaven.filters import Filter

AtomicInteger = jpy.get_type("java.util.concurrent.atomic.AtomicInteger")

counter = AtomicInteger(0)
barrier = Barrier()

# Filter A: counts the rows it examines and declares the Barrier
filter_a = Filter.from_("counter.incrementAndGet() > 0").with_declared_barriers(barrier)

# Filter B: respects the Barrier, so it runs after A has examined every row
filter_b = Filter.from_("counter.get() == 10").with_respected_barriers(barrier)

source = empty_table(10).update("Key = i")
result = source.where([filter_a, filter_b])
```

Because `filter_a` examines all ten rows first, `filter_b` sees a count of 10, and `result` keeps all ten rows.

### Multiple Barriers

One expression can respect more than one Barrier. In this example, `A` and `B` each count the rows they process and declare their own Barrier:

- `C` respects both Barriers, so it reads both counters after `A` and `B` finish. Every row of `C` holds `12000000`.
- `D` respects only `barrier_a`, so it reads `counter_a` after `A` finishes. Every row of `D` holds `6000000`. `D` does not need to wait for `B`, although the output looks the same either way.

```python order=result
import jpy
from deephaven import empty_table, agg
from deephaven.concurrency_control import Barrier
from deephaven.table import Selectable

AtomicInteger = jpy.get_type("java.util.concurrent.atomic.AtomicInteger")

counter_a = AtomicInteger(0)
counter_b = AtomicInteger(0)
barrier_a = Barrier()
barrier_b = Barrier()

# Column A counts its rows and declares barrier_a
col_a = Selectable.parse("A = counter_a.incrementAndGet()").with_declared_barriers(
    barrier_a
)

# Column B counts its rows and declares barrier_b
col_b = Selectable.parse("B = counter_b.incrementAndGet()").with_declared_barriers(
    barrier_b
)

# Column C respects both Barriers
col_c = Selectable.parse(
    "C = counter_a.get() + counter_b.get()"
).with_respected_barriers([barrier_a, barrier_b])

# Column D respects only barrier_a
col_d = Selectable.parse("D = counter_a.get()").with_respected_barriers(barrier_a)

result = (
    empty_table(6_000_000)
    .update([col_a, col_b, col_c, col_d])
    .agg_by(
        [
            agg.min_("MinC = C"),
            agg.max_("MaxC = C"),
            agg.min_("MinD = D"),
            agg.max_("MaxD = D"),
        ]
    )
)
```

`MinC` and `MaxC` are both 12000000, and `MinD` and `MaxD` are both 6000000.

## Rules

- One expression declares a given Barrier. A second declaration is an error.
- The declaring and respecting expressions are arguments of the same [`select`](../../table-operations/select/select.md), [`update`](../../table-operations/select/update.md), or [`where`](../../table-operations/filter/where.md) call.
- The declaring expression comes first, left to right. The engine raises an error if a Barrier is respected before it is declared, or never declared.
- A constant-valued [`Selectable`](./Selectable.md) cannot declare or respect a Barrier. A [`Filter`](./Filter.md) has no such restriction.

A constant-valued `Selectable` is a literal, or literals joined by binary operators and optionally parenthesized, such as `A = 1` or `A = 1 + 2`. The engine never evaluates a constant per row, so it has nothing to order. An expression that calls a method, such as `counter.incrementAndGet()`, is not constant.

## Barriers and serial execution

A Barrier orders expressions against each other, not the rows inside one. [`with_serial`](./ConcurrencyControl.md#with_serial) orders the rows inside one. [`with_serial` versus Barriers](./ConcurrencyControl.md#with_serial-versus-barriers) describes when you need each.

## Implicit Barriers

With [implicit Barriers](../../../conceptual/query-engine/parallelization.md#implicit-barriers), Deephaven orders serial columns for you. Each serial column in a [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md) waits for every earlier serial column in the same call, and you create no Barrier objects.

A column is serial if you mark it with [`with_serial`](./ConcurrencyControl.md#with_serial). When [`QueryTable.statelessSelectByDefault`](../../../conceptual/query-table-configuration.md#stateless-by-default) is `false`, unmarked columns can be serial too, and implicit Barriers are on by default. Otherwise, turn them on with [`QueryTable.serialSelectImplicitBarriers`](../../../conceptual/query-table-configuration.md#stateless-by-default).

## Related documentation

- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Query table configuration](../../../conceptual/query-table-configuration.md)
- [Predicate pushdown](../../../how-to-guides/predicate-pushdown.md)
- [ConcurrencyControl](./ConcurrencyControl.md)
- [Selectable](./Selectable.md)
- [Filter](./Filter.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`agg_by`](../../table-operations/group-and-aggregate/aggBy.md)
- [`AggMax`](../../table-operations/group-and-aggregate/AggMax.md)
- [`AggMin`](../../table-operations/group-and-aggregate/AggMin.md)
- [`select`](../../table-operations/select/select.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [Barrier Pydoc](/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.Barrier)
