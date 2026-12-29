---
title: Barrier
---

A Barrier is an object that makes one expression finish before another starts. The two expressions are either column calculations ([`Selectable`](./Selectable.md)) in the same [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md), or filters ([`Filter`](./Filter.md)) in the same [`where`](../../table-operations/filter/where.md). The expression that **declares** the Barrier runs first. Each expression that **respects** it waits.

## Why use a Barrier?

Most queries need no Barrier. When one column uses another column's result, Deephaven already computes them in order.

Deephaven cannot see a dependency that goes through something outside the table, such as a cache that one column fills and another reads. It can run those two columns at the same time. Declare a Barrier on the column that fills the cache, and respect it on the column that reads it. The [example below](#example-what-a-barrier-changes) shows the difference.

## Create a Barrier

Groovy has no Barrier class. Use a new `Object`:

```groovy syntax
barrier = new Object()
```

Create one for each ordering constraint. A Barrier has exactly one declaring expression, so one object cannot order two independent pairs.

### How Deephaven matches a Barrier

A plain `new Object()` matches only itself. Other objects can surprise you:

- A [`Filter`](./Filter.md) compares Barriers with `equals` and `hashCode`, so two equal instances count as one Barrier.
- A [`Selectable`](./Selectable.md) compares Barriers by identity. A distinct but equal instance does not match, and the call fails with a "not defined" error.

A `String`, boxed number, or `List` overrides `equals`, so it behaves differently in the two cases.

## Use a Barrier

This page calls a [`Selectable`](./Selectable.md) or a [`Filter`](./Filter.md) an _expression_. Both implement [`ConcurrencyControl`](./ConcurrencyControl.md), which provides two methods:

- [`withDeclaredBarriers`](./ConcurrencyControl.md#withdeclaredbarriers): this expression goes first.
- [`withRespectedBarriers`](./ConcurrencyControl.md#withrespectedbarriers): this expression waits until the expressions that declare these Barriers finish.

Use a `Selectable` with [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md), and a `Filter` with [`where`](../../table-operations/filter/where.md). [`view`](../../table-operations/select/view.md), [`updateView`](../../table-operations/select/update-view.md), and [`lazyUpdate`](../../table-operations/select/lazy-update.md) also accept a `Selectable`, but [Barriers do not order their columns](./Selectable.md#table-operations-that-accept-a-selectable): `view` and `updateView` reject a respected Barrier, and `lazyUpdate` ignores it.

### Example: what a Barrier changes

Column `A` counts the rows it processes in a shared counter, and column `B` reads the counter. `B` is correct only after `A` has processed every row, so `A` declares a Barrier and `B` respects it.

Deephaven can compute `A` and `B` at the same time, and it can split `A` across threads when more than one is available. A table of 6,000,000 rows is above the default [`QueryTable.minimumParallelSelectRows`](../../../conceptual/query-table-configuration.md#parallel-processing-with-select-and-update) of 4,194,304. The counter is an `AtomicInteger`, which is safe to update from several threads.

```groovy order=result
import io.deephaven.api.Selectable
import java.util.concurrent.atomic.AtomicInteger
import static io.deephaven.api.agg.Aggregation.AggMax
import static io.deephaven.api.agg.Aggregation.AggMin

counter = new AtomicInteger(0)
barrier = new Object()

// Column A counts the rows it processes and declares the Barrier
colA = Selectable.parse("A = counter.incrementAndGet()")
    .withDeclaredBarriers(barrier)

// Column B reads the counter, so it waits until A has processed every row
colB = Selectable.parse("B = counter.get()")
    .withRespectedBarriers(barrier)

result = emptyTable(6_000_000)
    .update([colA, colB])
    .aggBy([AggMin("MinB = B"), AggMax("MaxB = B")])
```

With the Barrier, every row of `B` holds `6000000`, so `MinB` and `MaxB` are equal.

Without the two Barrier calls, `A` and `B` are independent, so `B` can read the counter while `A` is still counting. `MinB` and `MaxB` can then differ, and the values change with hardware and scheduling.

### Example: coordinate two filters

[`Filter`](./Filter.md) objects use Barriers in [`where`](../../table-operations/filter/where.md) in the same way. In this example, `filterA` counts the rows it examines, and `filterB` keeps rows only when the count has reached 10.

This example shows only the syntax: for this small in-memory table, the result is the same without the Barrier. With other data sources, Deephaven can move a later filter ahead of an earlier one, for example through [predicate pushdown](../../../how-to-guides/predicate-pushdown.md). The Barrier keeps `filterB` after `filterA`.

```groovy order=result
import io.deephaven.api.filter.Filter
import java.util.concurrent.atomic.AtomicInteger

counter = new AtomicInteger(0)
barrier = new Object()

// Filter A: counts the rows it examines and declares the Barrier
filterA = Filter.from("counter.incrementAndGet() > 0")[0]
    .withDeclaredBarriers(barrier)

// Filter B: respects the Barrier, so it runs after A has examined every row
filterB = Filter.from("counter.get() == 10")[0]
    .withRespectedBarriers(barrier)

source = emptyTable(10).update("Key = i")
result = source.where(Filter.and(filterA, filterB))
```

Because `filterA` examines all ten rows first, `filterB` sees a count of 10, and `result` keeps all ten rows.

### Multiple Barriers

One expression can respect more than one Barrier. In this example, `A` and `B` each count the rows they process and declare their own Barrier:

- `C` respects both Barriers, so it reads both counters after `A` and `B` finish. Every row of `C` holds `12000000`.
- `D` respects only `barrierA`, so it reads `counterA` after `A` finishes. Every row of `D` holds `6000000`. `D` does not need to wait for `B`, although the output looks the same either way.

```groovy order=result
import io.deephaven.api.Selectable
import java.util.concurrent.atomic.AtomicInteger
import static io.deephaven.api.agg.Aggregation.AggMax
import static io.deephaven.api.agg.Aggregation.AggMin

counterA = new AtomicInteger(0)
counterB = new AtomicInteger(0)
barrierA = new Object()
barrierB = new Object()

// Column A counts its rows and declares barrierA
colA = Selectable.parse("A = counterA.incrementAndGet()")
    .withDeclaredBarriers(barrierA)

// Column B counts its rows and declares barrierB
colB = Selectable.parse("B = counterB.incrementAndGet()")
    .withDeclaredBarriers(barrierB)

// Column C respects both Barriers
colC = Selectable.parse("C = counterA.get() + counterB.get()")
    .withRespectedBarriers(barrierA, barrierB)

// Column D respects only barrierA
colD = Selectable.parse("D = counterA.get()")
    .withRespectedBarriers(barrierA)

result = emptyTable(6_000_000)
    .update([colA, colB, colC, colD])
    .aggBy([
        AggMin("MinC = C"),
        AggMax("MaxC = C"),
        AggMin("MinD = D"),
        AggMax("MaxD = D"),
    ])
```

`MinC` and `MaxC` are both 12000000, and `MinD` and `MaxD` are both 6000000.

## Rules

- One expression declares a given Barrier. A second declaration is an error.
- The declaring and respecting expressions are arguments of the same [`select`](../../table-operations/select/select.md), [`update`](../../table-operations/select/update.md), or [`where`](../../table-operations/filter/where.md) call.
- The declaring expression comes first, left to right. The engine raises an error if a Barrier is respected before it is declared, or never declared.
- A constant-valued [`Selectable`](./Selectable.md) cannot declare or respect a Barrier. A [`Filter`](./Filter.md) has no such restriction.

A constant-valued `Selectable` is a literal, or literals joined by binary operators and optionally parenthesized, such as `A = 1` or `A = 1 + 2`. The engine never evaluates a constant per row, so it has nothing to order. An expression that calls a method, such as `counter.incrementAndGet()`, is not constant.

## Barriers and serial execution

A Barrier orders expressions against each other, not the rows inside one. [`withSerial`](./ConcurrencyControl.md#withserial) orders the rows inside one. [`withSerial` versus Barriers](./ConcurrencyControl.md#withserial-versus-barriers) describes when you need each.

## Implicit Barriers

With [implicit Barriers](../../../conceptual/query-engine/parallelization.md#implicit-barriers), Deephaven orders serial columns for you. Each serial column in a [`select`](../../table-operations/select/select.md) or [`update`](../../table-operations/select/update.md) waits for every earlier serial column in the same call, and you create no Barrier objects.

A column is serial if you mark it with [`withSerial`](./ConcurrencyControl.md#withserial). When [`QueryTable.statelessSelectByDefault`](../../../conceptual/query-table-configuration.md#stateless-by-default) is `false`, unmarked columns can be serial too, and implicit Barriers are on by default. Otherwise, turn them on with [`QueryTable.serialSelectImplicitBarriers`](../../../conceptual/query-table-configuration.md#stateless-by-default).

## Related documentation

- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Query table configuration](../../../conceptual/query-table-configuration.md)
- [Predicate pushdown](../../../how-to-guides/predicate-pushdown.md)
- [ConcurrencyControl](./ConcurrencyControl.md)
- [Selectable](./Selectable.md)
- [Filter](./Filter.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`aggBy`](../../table-operations/group-and-aggregate/aggBy.md)
- [`AggMax`](../../table-operations/group-and-aggregate/AggMax.md)
- [`AggMin`](../../table-operations/group-and-aggregate/AggMin.md)
- [`select`](../../table-operations/select/select.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [ConcurrencyControl Javadoc](/core/javadoc/io/deephaven/api/ConcurrencyControl.html)
