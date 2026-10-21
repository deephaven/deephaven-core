---
title: Run stateful formulas and filters safely
---

<!-- DRAFT for DOC-2007. Follow-up to PR #7457; do not publish until #7457 merges and the examples have snapshots. -->

A formula or filter is **stateful** when its result depends on state that changes while the query runs, such as a counter, a running total, or a log file, or on the order in which rows are processed. Deephaven runs formulas and filters in parallel by default, so a stateful formula or filter can return wrong results, or results that change from run to run. This guide shows how to tell whether a query needs attention, how to make a formula or filter safe with [`withSerial`](../../reference/query-language/types/ConcurrencyControl.md#withserial), and how to order two columns or two filters with a [Barrier](../../reference/query-language/types/Barrier.md).

## Decide what a formula or filter needs

Most formulas and filters need nothing. A formula or filter is **stateless** when each row's result depends only on that row's input values and nothing else. Keep a stateless formula or filter as a plain string, such as `"Total = Price * Quantity"` or `"Price > 100"`.

Use this table to choose when a formula or filter is stateful:

| The formula or filter...                                                                         | Use                                                                                  |
| ------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------ |
| Uses only the current row's values and has no side effects                                       | A plain string                                                                       |
| Modifies shared state, writes a file, or depends on the order of rows                            | [`withSerial`](#run-a-formula-in-row-order)                                          |
| Must wait until another column or filter has processed all of its rows                           | A [Barrier](#order-two-columns-with-a-barrier)                                       |
| Modifies shared state that another column or filter also uses, and must wait for that expression | `withSerial` on each expression, plus a [Barrier](#order-two-columns-with-a-barrier) |

To check a formula, ask three questions. Does it modify a variable that other rows also use? Does it write to a file or another external resource? Does its result for one row depend on what happened for earlier rows? A "yes" to any of them means the formula is stateful. [Prefer stateless functions](#prefer-stateless-functions) shows the difference with an example.

## Prefer stateless functions

Know whether each Groovy closure you call in a query string is stateless or stateful. A stateless function has no side effects: it doesn't modify any object outside its own scope. Its result also doesn't depend on execution order, so the engine can evaluate the calls in any order. The following stateless function extracts elements from a list.

```groovy test-set=2
myList = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]

getElementStateless = { idx ->
    return myList[idx]
}

tStateless = emptyTable(10).update("X = getElementStateless(ii)")
```

`getElementStateless` is stateless because it reads `myList` but never changes it. It could be evaluated in any order and give the same result.

A stateful function modifies objects outside its local scope: it doesn't leave the world as it found it. Its result can also depend on execution order. The engine assumes functions in query strings are stateless, so it may evaluate rows in any order, including in parallel.

To make the engine evaluate a query string in row order, wrap it with [`Selectable.parse`](/core/javadoc/io/deephaven/api/Selectable.html#parse(java.lang.String)) and call [`withSerial`](../../reference/query-language/types/ConcurrencyControl.md#withserial) on the result. In the following example, the `update` call that uses a stateful closure produces the same table as `tStateless` because the query string is marked serial.

```groovy test-set=2
import io.deephaven.api.Selectable

myList = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
idx = 0

getElementStateful = {
    idx += 1  // This modifies idx!
    return myList[idx - 1]
}

tStateful = emptyTable(10).update(
    // update accepts a list of Selectable objects, so wrap the serial Selectable in List.of
    List.of(Selectable.parse("X = getElementStateful()").withSerial())
)
```

Print `idx` to verify that `getElementStateful` changed it.

```groovy test-set=2 order=:log
println idx
```

Queries should use stateless functions whenever possible because:

- They minimize side effects when called.
- Their result does not depend on the order of evaluation, so you don't need [`withSerial`](../../reference/query-language/types/ConcurrencyControl.md#withserial).
- The engine is free to choose the execution order, including evaluating them in parallel where it supports it.

## Run a formula in row order

[`withSerial`](../../reference/query-language/types/ConcurrencyControl.md#withserial) makes Deephaven evaluate a column's rows one at a time, in row order. Use it for a formula that assigns IDs from a counter, accumulates a running total, or writes to a file.

The following example assigns each row an ID from a shared counter. The table has 6,000,000 rows, which is large enough for Deephaven to split a column across threads. The last column counts rows whose ID does not match their row position:

```groovy order=result
import io.deephaven.api.Selectable
import java.util.concurrent.atomic.AtomicInteger
import static io.deephaven.api.agg.Aggregation.AggSum

counter = new AtomicInteger(0)

// Remove withSerial() to let Deephaven evaluate the column in parallel
idColumn = Selectable.parse("ID = counter.getAndIncrement()").withSerial()

result = emptyTable(6_000_000)
    .update([idColumn])
    .update("OutOfOrder = ID != ii ? 1 : 0")
    .aggBy([AggSum("OutOfOrder")])
```

With `withSerial`, `OutOfOrder` is 0, because each row receives the ID that matches its position. Without it, almost every row receives a different ID, and the count changes from run to run. In one run it was 5,998,722.

## Run a filter in row order

A serial filter also evaluates its rows one at a time, in row order. Use it for a filter whose result depends on a counter or on earlier rows.

The following example keeps the first 100 rows of a large table by counting the rows the filter has seen:

```groovy order=result
import io.deephaven.api.filter.Filter
import java.util.concurrent.atomic.AtomicInteger
import static io.deephaven.api.agg.Aggregation.AggCount
import static io.deephaven.api.agg.Aggregation.AggMax
import static io.deephaven.api.agg.Aggregation.AggMin

counter = new AtomicInteger(0)

// Remove withSerial() to let Deephaven evaluate the filter in parallel
keepFirst100 = Filter.from("counter.getAndIncrement() < 100")[0].withSerial()

result = emptyTable(6_000_000)
    .update("X = ii")
    .where(keepFirst100)
    .aggBy([AggCount("Rows"), AggMin("FirstX = X"), AggMax("LastX = X")])
```

With `withSerial`, the filter keeps rows 0 through 99, so `LastX` is 99. Without it, the filter still keeps 100 rows, but they come from anywhere in the table.

## Order two columns with a Barrier

A serial column still runs at the same time as other columns. A [Barrier](../../reference/query-language/types/Barrier.md) makes one column finish all of its rows before another column starts. Use one when a column reads state that another column writes, such as a cache or a running total. In Groovy, any Java object can serve as a Barrier.

The following example counts rows in column `A` and reads the finished count in column `B`:

```groovy order=result
import io.deephaven.api.Selectable
import java.util.concurrent.atomic.AtomicInteger
import static io.deephaven.api.agg.Aggregation.AggMax
import static io.deephaven.api.agg.Aggregation.AggMin

counter = new AtomicInteger(0)
barrier = new Object()

colA = Selectable.parse("A = counter.incrementAndGet()")
    .withDeclaredBarriers(barrier)
colB = Selectable.parse("B = counter.get()")
    .withRespectedBarriers(barrier)

result = emptyTable(6_000_000)
    .update([colA, colB])
    .aggBy([AggMin("MinB = B"), AggMax("MaxB = B")])
```

With the Barrier, every row of `B` holds 6000000, so `MinB` and `MaxB` are equal. Without it, `B` can read the counter while `A` is still counting, and the two values differ.

A Barrier orders columns relative to each other and does not make a column serial. If a column writes state that is not thread-safe, also mark it with `withSerial`.

## Order two filters with a Barrier

Filters use Barriers the same way as columns do. Deephaven usually runs filters in the order given, but it can reorder them, for example to run a cheap filter first when a data source can answer it ([predicate pushdown](../predicate-pushdown.md)). Declare a Barrier on the filter that must run first, and respect it on the filter that must wait. [Barrier](../../reference/query-language/types/Barrier.md) shows a filter example.

## Troubleshoot unexpected results

- **The results differ from run to run.** A stateful formula or filter is running in parallel. Mark it with `withSerial`, or order it with a Barrier.
- **A fix makes no visible difference on a small table.** Deephaven splits a column across threads only when it processes 4,194,304 rows or more. Test with a table above that size, or see [Query table configuration](../../conceptual/query-table-configuration.md#parallel-processing-with-select) for the property.
- **A Barrier raises an error.** Each Barrier needs exactly one declaring expression in the same `select`, `update`, or `where` call, placed before every expression that respects it. [Barrier](../../reference/query-language/types/Barrier.md) lists the rules.

## Related documentation

- [Parallelization](../../conceptual/query-engine/parallelization.md)
- [Query table configuration](../../conceptual/query-table-configuration.md)
- [Select and create columns](../use-select-view-update.md)
- [Filter table data](../use-filters.md)
- [Threads for formula evaluation](./formula-threads.md)
- [Predicate Pushdown Filtering](../predicate-pushdown.md)
- [Selectable](../../reference/query-language/types/Selectable.md)
- [Filter](../../reference/query-language/types/Filter.md)
- [Barrier](../../reference/query-language/types/Barrier.md)
- [ConcurrencyControl](../../reference/query-language/types/ConcurrencyControl.md)
- [`where`](../../reference/table-operations/filter/where.md)
- [`update`](../../reference/table-operations/select/update.md)
- [ConcurrencyControl Javadoc](/core/javadoc/io/deephaven/api/ConcurrencyControl.html)
