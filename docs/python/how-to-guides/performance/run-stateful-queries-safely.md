---
title: Run stateful formulas and filters safely
---

<!-- DRAFT for DOC-2007. Follow-up to PR #7457; do not publish until #7457 merges and the examples have snapshots. -->

A formula or filter is **stateful** when its result depends on state that changes while the query runs, such as a counter, a running total, or a log file, or on the order in which rows are processed. Deephaven runs formulas and filters in parallel by default, so a stateful formula or filter can return wrong results, or results that change from run to run. This guide shows how to tell whether a query needs attention, how to make a formula or filter safe with [`with_serial`](../../reference/query-language/types/ConcurrencyControl.md#with_serial), and how to order two columns or two filters with a [Barrier](../../reference/query-language/types/Barrier.md).

## Decide what a formula or filter needs

Most formulas and filters need nothing. A formula or filter is **stateless** when each row's result depends only on that row's input values and nothing else. Keep a stateless formula or filter as a plain string, such as `"Total = Price * Quantity"` or `"Price > 100"`.

Use this table to choose when a formula or filter is stateful:

| The formula or filter...                                                                         | Use                                                                                   |
| ------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------- |
| Uses only the current row's values and has no side effects                                       | A plain string                                                                        |
| Modifies shared state, writes a file, or depends on the order of rows                            | [`with_serial`](#run-a-formula-in-row-order)                                          |
| Must wait until another column or filter has processed all of its rows                           | A [Barrier](#order-two-columns-with-a-barrier)                                        |
| Modifies shared state that another column or filter also uses, and must wait for that expression | `with_serial` on each expression, plus a [Barrier](#order-two-columns-with-a-barrier) |

To check a formula, ask three questions. Does it modify a variable that other rows also use? Does it write to a file or another external resource? Does its result for one row depend on what happened for earlier rows? A "yes" to any of them means the formula is stateful. [Prefer stateless functions](#prefer-stateless-functions) shows the difference with an example.

> [!NOTE]
> A formula or filter that calls a Python function runs in parallel only on a [free-threaded](../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading) Python build. On a build that is not free-threaded, Python callbacks never race. Mark them serial anyway, so the query stays correct when the build changes.

## Prefer stateless functions

Know whether each Python function you call in a query string is stateless or stateful. A stateless function has no side effects: it doesn't modify any object outside its own scope. Its result also doesn't depend on execution order, so the engine can evaluate the calls in any order. The following stateless function extracts elements from a list.

```python test-set=2
from deephaven import empty_table

my_list = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]


def get_element_stateless(idx) -> int:
    return my_list[idx]


t_stateless = empty_table(10).update("X = get_element_stateless(ii)")
```

`get_element_stateless` is stateless because it reads `my_list` but never changes it. It could be evaluated in any order and give the same result.

A stateful function modifies objects outside its local scope: it doesn't leave the world as it found it. Its result can also depend on execution order. The engine assumes functions in query strings are stateless, so it may evaluate rows in any order, including in parallel.

To make the engine evaluate a query string in row order, wrap it with [`Selectable.parse`](/core/pydoc/code/deephaven.table.html#deephaven.table.Selectable) and call [`with_serial`](../../reference/query-language/types/ConcurrencyControl.md#with_serial) on the result. In the following example, the `update` call that uses a stateful function produces the same table as `t_stateless` because the query string is marked serial.

```python test-set=2
from deephaven.table import Selectable

my_list = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
idx = 0


def get_element_stateful() -> int:
    global idx
    idx += 1  # This modifies idx!
    return my_list[idx - 1]


t_stateful = empty_table(10).update(
    Selectable.parse("X = get_element_stateful()").with_serial()
)
```

Print `idx` to verify that `get_element_stateful` changed it.

```python test-set=2 order=:log
print(idx)
```

Queries should use stateless functions whenever possible because:

- They minimize side effects when called.
- Their result does not depend on the order of evaluation, so you don't need [`with_serial`](../../reference/query-language/types/ConcurrencyControl.md#with_serial).
- The engine is free to choose the execution order, including evaluating them in parallel where it supports it.

## Run a formula in row order

[`with_serial`](../../reference/query-language/types/ConcurrencyControl.md#with_serial) makes Deephaven evaluate a column's rows one at a time, in row order. Use it for a formula that assigns IDs from a counter, accumulates a running total, or writes to a file.

The following example assigns each row an ID from a shared counter. The counter is a Java `AtomicInteger` rather than a Python object, so the example behaves the same on every Python build. The table has 6,000,000 rows, which is large enough for Deephaven to split a column across threads. The last column counts rows whose ID does not match their row position:

```python order=result
import jpy
from deephaven import empty_table, agg
from deephaven.table import Selectable

AtomicInteger = jpy.get_type("java.util.concurrent.atomic.AtomicInteger")

counter = AtomicInteger(0)

# Remove with_serial() to let Deephaven evaluate the column in parallel
id_column = Selectable.parse("ID = counter.getAndIncrement()").with_serial()

result = (
    empty_table(6_000_000)
    .update([id_column])
    .update("OutOfOrder = ID != ii ? 1 : 0")
    .agg_by([agg.sum_("OutOfOrder")])
)
```

With `with_serial`, `OutOfOrder` is 0, because each row receives the ID that matches its position. Without it, almost every row receives a different ID, and the count changes from run to run. In one run it was 5,902,534.

## Run a filter in row order

A serial filter also evaluates its rows one at a time, in row order. Use it for a filter whose result depends on a counter or on earlier rows.

The following example keeps the first 100 rows of a large table by counting the rows the filter has seen:

```python order=result
import jpy
from deephaven import empty_table, agg
from deephaven.filters import Filter

AtomicInteger = jpy.get_type("java.util.concurrent.atomic.AtomicInteger")

counter = AtomicInteger(0)

# Remove with_serial() to let Deephaven evaluate the filter in parallel
keep_first_100 = Filter.from_("counter.getAndIncrement() < 100").with_serial()

result = (
    empty_table(6_000_000)
    .update("X = ii")
    .where(keep_first_100)
    .agg_by([agg.count_("Rows"), agg.min_("FirstX = X"), agg.max_("LastX = X")])
)
```

With `with_serial`, the filter keeps rows 0 through 99, so `LastX` is 99. Without it, the filter still keeps 100 rows, but they come from anywhere in the table. In two runs, `LastX` was 2,625,023 and 1,125,054.

## Order two columns with a Barrier

A serial column still runs at the same time as other columns. A [Barrier](../../reference/query-language/types/Barrier.md) makes one column finish all of its rows before another column starts. Use one when a column reads state that another column writes, such as a cache or a running total.

The following example counts rows in column `A` and reads the finished count in column `B`:

```python order=result
import jpy
from deephaven import empty_table, agg
from deephaven.concurrency_control import Barrier
from deephaven.table import Selectable

AtomicInteger = jpy.get_type("java.util.concurrent.atomic.AtomicInteger")

counter = AtomicInteger(0)
barrier = Barrier()

col_a = Selectable.parse("A = counter.incrementAndGet()").with_declared_barriers(
    barrier
)
col_b = Selectable.parse("B = counter.get()").with_respected_barriers(barrier)

result = (
    empty_table(6_000_000)
    .update([col_a, col_b])
    .agg_by([agg.min_("MinB = B"), agg.max_("MaxB = B")])
)
```

With the Barrier, every row of `B` holds 6000000, so `MinB` and `MaxB` are equal. Without it, `B` can read the counter while `A` is still counting, and the two values differ.

A Barrier orders columns relative to each other and does not make a column serial. If a column writes state that is not thread-safe, also mark it with `with_serial`.

## Order two filters with a Barrier

Filters use Barriers the same way as columns. Deephaven usually runs filters in the order given, but it can reorder them, for example to run a cheap filter first when a data source can answer it ([predicate pushdown](../predicate-pushdown.md)). Declare a Barrier on the filter that must run first, and respect it on the filter that must wait. [Barrier](../../reference/query-language/types/Barrier.md) shows a filter example.

## Troubleshoot unexpected results

- **The results differ from run to run.** A stateful formula or filter is running in parallel. Mark it with `with_serial`, or order it with a Barrier.
- **A fix makes no visible difference on a small table.** Deephaven splits a column across threads only when it processes 4,194,304 rows or more. Test with a table above that size, or see [Query table configuration](../../conceptual/query-table-configuration.md#parallel-processing-with-select) for the property.
- **A Barrier raises an error.** Each Barrier needs exactly one declaring expression in the same `select`, `update`, or `where` call, placed before every expression that respects it. [Barrier](../../reference/query-language/types/Barrier.md) lists the rules.
- **The Python function never races.** Python callbacks are evaluated in parallel only on a free-threaded Python build, so a race may appear only after a Python upgrade.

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
- [ConcurrencyControl Pydoc](/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.ConcurrencyControl)
