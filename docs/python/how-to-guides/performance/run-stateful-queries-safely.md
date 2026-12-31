---
title: Run stateful formulas and filters safely
---

A formula or filter is **stateful** when it changes something outside itself, such as a counter or a log file, or when its result depends on state that changes while the query runs or on the order in which rows are processed. Deephaven runs formulas and filters in parallel by default, so a stateful formula or filter can return wrong results, or results that change from run to run. This guide shows how to tell whether a query needs attention, how to make a formula or filter safe with [`with_serial`](../../reference/query-language/types/ConcurrencyControl.md#with_serial), and how to order two columns or two filters with a [Barrier](../../reference/query-language/types/Barrier.md).

## Decide what a formula or filter needs

Most formulas and filters need nothing. A formula or filter is **stateless** when each row's result depends only on that row's input values and it changes nothing outside itself. Keep a stateless formula or filter as a plain string, such as `"Total = Price * Quantity"` or `"Price > 100"`.

Find what your formula or filter does:

| The formula or filter...                                                  | Use                                                                                                       |
| ------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| Uses only the current row's values and has no side effects                | A plain string                                                                                            |
| Changes state that nothing else uses, or depends on the order of rows     | [`with_serial`](#run-a-formula-in-row-order)                                                              |
| Reads what another column or filter in the same call finishes writing     | A [Barrier](#order-two-columns-with-a-barrier), plus `with_serial` on the writer unless it is thread-safe |
| Changes state that another column or filter in the same call also changes | `with_serial` on each, plus a [Barrier](#order-two-columns-with-a-barrier)                                |
| Shares state with another table                                           | Thread-safe code, such as a lock                                                                          |

A formula is stateful if it changes a variable that other rows use, writes to a file or another external resource, or gives a result that depends on earlier rows. [Prefer stateless functions](#prefer-stateless-functions) shows the difference with an example.

Put stateful formulas in [`select`](../../reference/table-operations/select/select.md) or [`update`](../../reference/table-operations/select/update.md), not [`view`](../../reference/table-operations/select/view.md), [`update_view`](../../reference/table-operations/select/update-view.md), or [`lazy_update`](../../reference/table-operations/select/lazy-update.md).

> [!NOTE]
> On any Python build, two columns that share state can run at the same time. See [Python formulas and free-threading](../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading).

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

A stateful function changes something outside itself, or depends on the order of calls. Deephaven assumes that functions in query strings are stateless, so it can call them in any order and in parallel.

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
- The engine is free to choose the execution order, including evaluating them in parallel.

## Run a formula in row order

[`with_serial`](../../reference/query-language/types/ConcurrencyControl.md#with_serial) makes Deephaven evaluate a column's rows one at a time, in row order. Use it for a formula that assigns IDs from a counter, accumulates a running total, or writes to a file. Serial counters and totals suit static data. On a ticking table, don't rely on them or on row order across updates. For a running total, use [`cum_sum`](../../reference/table-operations/update-by-operations/cum-sum.md) with [`update_by`](../../reference/table-operations/update-by-operations/updateBy.md).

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

With `with_serial`, `OutOfOrder` is 0, because each row receives the ID that matches its position. Without it, many rows can receive a different ID, and the count can change from run to run.

## Run a filter in row order

A serial filter also evaluates its rows one at a time, in row order. Use it for a filter whose result depends on a counter or on earlier rows. Serial counters suit static data. On a ticking table, don't rely on them. To keep the first rows of a table, use [`head`](../../reference/table-operations/filter/head.md).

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

With `with_serial`, the filter keeps rows 0 through 99, so `LastX` is 99. Without it, the filter can keep different rows.

## Order two columns with a Barrier

A serial column can still run at the same time as other columns. A [Barrier](../../reference/query-language/types/Barrier.md) makes one column finish all of its rows before another column starts. Use one when a column reads state that another column writes, such as a cache or a running total.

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

With the Barrier, every row of `B` holds 6000000, so `MinB` and `MaxB` are equal. Without it, `B` can read the counter while `A` is still counting, so the two values can differ.

A Barrier orders columns relative to each other and does not make a column serial. If a column writes state that is not thread-safe, also mark it with `with_serial`.

## Order two filters with a Barrier

Filters use Barriers the same way as columns. Deephaven can reorder filters, but a serial filter [keeps its place](../../reference/table-operations/filter/where.md#control-filter-evaluation-order). To make one filter that is not serial run before another, declare a Barrier on it and respect that Barrier on the other. [Barrier](../../reference/query-language/types/Barrier.md) shows a filter example.

## Troubleshoot unexpected results

- **The results differ from run to run.** A stateful formula or filter may be running in parallel. Use the [table above](#decide-what-a-formula-or-filter-needs) to choose a fix.
- **A fix makes no visible difference on a small table.** Deephaven splits a column or filter across threads only when there are enough rows. Test with a large table. The thresholds are set for [`where`](../../conceptual/query-table-configuration.md#parallel-processing-with-where) and for [`select` and `update`](../../conceptual/query-table-configuration.md#parallel-processing-with-select-and-update).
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
- [`head`](../../reference/table-operations/filter/head.md)
- [`update`](../../reference/table-operations/select/update.md)
- [ConcurrencyControl Pydoc](/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.ConcurrencyControl)
