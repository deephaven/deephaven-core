---
title: Parallelization
---

Parallelization is running multiple calculations at the same time on different CPU cores instead of one after another. Deephaven automatically parallelizes table operations like [`select`](../../reference/table-operations/select/select.md), [`update`](../../reference/table-operations/select/update.md), and [`where`](../../reference/table-operations/filter/where.md) to make queries faster, with no configuration required. This guide explains how that parallelization works and when you need to control it.

> [!IMPORTANT]
> **Breaking change in Deephaven 41.0**: In version 0.40.0 and earlier, Deephaven ran a formula in parallel only when it could tell the formula was safe, and ran the rest, such as formulas that call your own functions, one row at a time. Deephaven 41.0 and later assumes all formulas are safe to run in parallel by default. Code that modifies shared variables or depends on rows being processed in a specific order can now produce incorrect results unless you mark it with [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial).
>
> **Quick check**: Does your code modify shared state, read state that changes while rows are processed, or depend on rows being processed in a specific order? If yes, see [Controlling execution order](#controlling-execution-order) below, or the [Crash Course guide](../../getting-started/crash-course/parallelization.md) for a faster introduction.

## Quick reference

| Situation                                                        | Example                                                       | Solution                                                                                                            |
| ---------------------------------------------------------------- | ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| A formula uses only its own row's values                         | `Total = Price * Quantity`                                    | Default (parallel)                                                                                                  |
| One formula updates shared state or needs rows in order          | A running counter or sequential IDs                           | [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial)                                     |
| One formula calls something that isn't thread-safe               | Writing to a file or log, or calling an unsynchronized client | [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial)                                     |
| One column needs another column to finish first                  | Column `B` reads a cache that column `A` fills                | [Barriers](#barriers)                                                                                               |
| Several columns share the same state or non-thread-safe resource | Two columns that call the same counter function               | [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) on each, plus [Barriers](#barriers) |
| Several tables share the same state or non-thread-safe resource  | Two tables whose formulas call the same counter function      | Thread-safe code, because [Barriers](#barriers) only work within one operation                                      |

## How parallelization works

Deephaven uses all available CPU cores to process queries faster in three ways: concurrent table updates, concurrent row calculations, and concurrent column calculations.

### Concurrent table updates

When you create multiple tables from the same source, Deephaven's update graph can update them concurrently. In this example, three independent tables derive from `market_data`:

```python ticking-table order=null
from deephaven import time_table

# Create a live table with rows arriving at one-second intervals
market_data = time_table("PT1s").update(
    [
        "Symbol = `SYM` + (int)(i % 5)",
        "Price = 100 + randomGaussian(0, 10)",
        "Volume = randomInt(100, 2000000)",
    ]
)

# Three independent transformations from the same source
with_metrics = market_data.update("Value = Price * Volume")
high_volume = market_data.where("Volume > 1000000")
recent_trades = market_data.tail(10)
```

When new data arrives in `market_data`, the update graph schedules `with_metrics`, `high_volume`, and `recent_trades` as independent notifications, which can run concurrently on different cores.

Deephaven tracks which tables depend on which through an internal structure called the [update graph](../dag.md). Independent tables (those that don't depend on each other) run in parallel automatically.

### Concurrent row calculations

Within a single table, Deephaven can split one column's calculation across cores. When you run `source.update("Total = Price * Quantity")`, Deephaven divides the rows into groups, assigns each group to a different CPU core, has each core calculate `Total` for its rows independently, and combines the results into the final `Total` column.

### Concurrent column calculations

Also within a single table, when you compute multiple columns in the same operation, Deephaven can calculate independent columns simultaneously. For example, in `source.update(["A = X * 2", "B = Y + 1"])`, columns `A` and `B` can be computed on different cores at the same time because neither depends on the other.

### What is and isn't parallelized

Deephaven parallelizes work at three levels. Each level has its own default and its own control:

| Level                                                                                                                                         | By default                                  | What controls it                                                                                                                                             |
| --------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Separate tables                                                                                                                               | Independent tables update at the same time. | Nothing to set. Code that several tables share must be thread-safe.                                                                                          |
| Columns in one [`select`](../../reference/table-operations/select/select.md) or [`update`](../../reference/table-operations/select/update.md) | Independent columns run at the same time.   | [Barriers](#barriers) make one column finish before another starts.                                                                                          |
| Rows in one column or filter                                                                                                                  | A large input is split across cores.        | [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) keeps the rows in order and never runs the formula concurrently with itself. |

The update graph never updates a table before the tables it depends on have finished. That ordering is automatic.

**Operations that split their own work across cores:**

- [`select`](../../reference/table-operations/select/select.md) and [`update`](../../reference/table-operations/select/update.md): independent columns run at the same time, and the rows of a large column are split into groups.
- [`where`](../../reference/table-operations/filter/where.md), [`where_one_of`](../../reference/table-operations/filter/where-one-of.md), and the filters that [`where_in`](../../reference/table-operations/filter/where-in.md) and [`where_not_in`](../../reference/table-operations/filter/where-not-in.md) build: the rows of a large input are split into groups.
- [`update_by`](../../reference/table-operations/update-by-operations/updateBy.md): each group of rows that share key values.
- [`sort`](../../reference/table-operations/sort/sort.md): the first sort of a large table. A live sorted table re-sorts only the rows that changed in each update.
- [`range_join`](../../reference/table-operations/join/range-join.md): each group of matching rows.
- [`transform`](../../reference/table-operations/partitioned-tables/transform.md) and [`proxy`](../../reference/table-operations/partitioned-tables/proxy.md) on a [partitioned table](../../how-to-guides/partitioned-tables.md): each constituent table is a separate task.

**Operations that are not currently parallelized:** joins other than [`range_join`](../../reference/table-operations/join/range-join.md), [aggregations](../../how-to-guides/dedicated-aggregations.md), [`ungroup`](../../reference/table-operations/group-and-aggregate/ungroup.md), [`head`](../../reference/table-operations/filter/head.md), [`tail`](../../reference/table-operations/filter/tail.md), [`merge`](../../reference/table-operations/merge/merge.md), and [`snapshot`](../../reference/table-operations/snapshot/snapshot.md). They still benefit from concurrent table updates.

**Deferred evaluation:** [`view`](../../reference/table-operations/select/view.md), [`update_view`](../../reference/table-operations/select/update-view.md), and [`lazy_update`](../../reference/table-operations/select/lazy-update.md) don't compute anything when you call them. They store the formula and evaluate it whenever a cell is read, on whichever thread reads it. That evaluation can itself happen in parallel, for example when a downstream [`update`](../../reference/table-operations/select/update.md) that reads the column is split across cores, and a row can be evaluated more than once. There is no single evaluation pass to serialize, so [`view`](../../reference/table-operations/select/view.md) and [`update_view`](../../reference/table-operations/select/update-view.md) reject [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial), and [`lazy_update`](../../reference/table-operations/select/lazy-update.md) takes only [formula strings](../../how-to-guides/formulas.md), so you cannot pass it a serial [`Selectable`](../../reference/query-language/types/Selectable.md).

**What you can control:** [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) and [Barriers](#barriers) apply only to formulas and filters, which is where your code usually runs. [`where_in`](../../reference/table-operations/filter/where-in.md), [`where_not_in`](../../reference/table-operations/filter/where-not-in.md), and [`range_join`](../../reference/table-operations/join/range-join.md) run only Deephaven's own code, which is always safe to run in parallel, so they have no per-call control. [`sort`](../../reference/table-operations/sort/sort.md) has none either, but it calls your code if you supply a custom comparator or sort objects that have your own `compareTo`. A large sort can call that code from several threads, so it must be thread-safe. A `transform` function, or the formula in [`rolling_formula_tick`](../../reference/table-operations/update-by-operations/rolling-formula-tick.md) and [`rolling_formula_time`](../../reference/table-operations/update-by-operations/rolling-formula-time.md), is your own code, and Deephaven runs it on several constituents or key groups at once with no per-call control, so make it thread-safe.

### Query phases and thread pools

Queries execute in two phases, and Deephaven uses a separate thread pool for each.

**Initialization**: Every table operation runs once when you call it, whether at the top of a script or later in a running console. Except for the deferred operations described above, which compute nothing yet, Deephaven computes the initial result from all existing data. Operations that parallelize, as described above, split their rows across cores on the operation initialization thread pool. The other operations run on the calling thread.

For live (refreshing) tables, Deephaven also registers the result in the [update graph](../dag.md) during initialization so it receives future updates.

**Updates**: After initialization, a live table updates whenever its source data changes. Each update can use the same concurrent row and column calculations as initialization, and independent tables update concurrently. This work runs on the update graph thread pool.

Both pools use all CPU cores by default. See [Configuration](#configuration) to size them.

## Python formulas and free-threading

Most Python builds use a global interpreter lock, or GIL, which lets only one thread at a time run Python code. Formulas and filters that call Python functions or read Python objects are Python-backed, and the GIL changes how Deephaven parallelizes them:

- On a non-free-threaded build, which has the GIL enabled, Deephaven never splits the calculation of one Python-backed column or filter across cores.
- On a [free-threaded Python build](https://docs.python.org/3/howto/free-threading-python.html), Deephaven splits the calculation of Python-backed columns and filters across cores like any other column or filter.

Shared state is not safe on either build. On a GIL-enabled build, two different Python-backed columns in the same [`update`](../../reference/table-operations/select/update.md) can still run concurrently on different threads, so their Python calls interleave even though the GIL lets only one of them execute Python code at any instant. Deephaven can also evaluate a column out of row order even when it does not split that column across cores. If your formula or filter has side effects that depend on row order, use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) no matter which Python build you run.

## When parallelization is safe by default

By default, Deephaven safely parallelizes operations that are **stateless**, meaning each row's result depends only on that row's input values.

**An operation is stateless if it**:

- Doesn't modify global variables, or read ones that change while rows are processed.
- Doesn't write to files or logs, or use other external resources, such as an unsynchronized client.
- Doesn't depend on which row is processed first.
- Produces the same output for the same input, regardless of when or how it runs.

Code that shares state or uses an external resource can still run in parallel if every access is [thread-safe](./engine-locking.md), for example because it holds a lock, and its result does not depend on row order. Otherwise, use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) as described in [Serial execution](#serial-execution).

**Examples of stateless operations**:

```python order=source1,result1,source2,result2,source3,result3,source4,result4
from deephaven import empty_table

# Pure column arithmetic
source1 = empty_table(10).update(["Price = i * 10.0", "Quantity = i"])
result1 = source1.update("Total = Price * Quantity")

# String manipulation
source2 = empty_table(10).update(["FirstName = `First` + i", "LastName = `Last` + i"])
result2 = source2.update("FullName = FirstName + ' ' + LastName")

# Conditional logic
source3 = empty_table(10).update("Age = i + 18")
result3 = source3.where("Age > 21")

# Built-in functions
source4 = empty_table(10).update("X = i * 2.0")
result4 = source4.update("SquareRoot = sqrt(X)")
```

> [!NOTE]
> These examples use small tables for clarity. Deephaven only splits one column's rows across cores once there are enough rows to be worth it, but separate columns can run at the same time on a table of any size. The examples illustrate the correctness contract, not a speedup.

## Controlling execution order

Most queries work correctly with automatic parallelization. Some code does not, such as code that uses a counter or modifies shared state. Deephaven provides two controls for these cases, [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) and [Barriers](#barriers). You apply them to one of two objects:

- **[`Selectable`](../../reference/query-language/types/Selectable.md)**: a column expression, used in [`select`](../../reference/table-operations/select/select.md) or [`update`](../../reference/table-operations/select/update.md).
- **[`Filter`](../../reference/query-language/types/Filter.md)**: a filter condition, used in [`where`](../../reference/table-operations/filter/where.md) or [`where_one_of`](../../reference/table-operations/filter/where-one-of.md).

The same methods apply to a [`Filter`](../../reference/query-language/types/Filter.md) as to a [`Selectable`](../../reference/query-language/types/Selectable.md).

To choose between them for your query, see [Run stateful formulas and filters safely](../../how-to-guides/performance/run-stateful-queries-safely.md). The two controls solve different problems:

- **[`with_serial`](../../reference/query-language/types/Selectable.md#with_serial)** processes the rows _within one column_ one at a time, in order. Other columns can still run at the same time. A serial filter also keeps its place among the other filters in the same [`where`](../../reference/table-operations/filter/where.md).
- **[Barriers](#barriers)** order columns _relative to each other_. One column finishes all its rows before another column starts. Rows within each column can still run in parallel.

When columns share state, you often need both. [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) protects the shared state within each column, and a [Barrier](#barriers) makes one column finish before the other starts.

### Serial execution

Serialization processes rows one at a time, in order, and never runs a column concurrently with itself. On a ticking table, [`select`](../../reference/table-operations/select/select.md) and [`update`](../../reference/table-operations/select/update.md) process the modified rows of each update before the added rows, so the order holds within each group, not across both. Use it when your code cannot safely run in parallel. For example, a formula that:

- Modifies global variables, or reads ones that change while rows are processed.
- Calls external functions that aren't safe to call from multiple threads at the same time.
- Depends on rows being processed in a specific order.

Without it, parallel execution can produce incorrect results, such as out-of-order values, gaps, or values that don't match what the formula intended.

> [!NOTE]
> Most queries don't need [serial execution](#serial-execution). Use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) only when parallelization causes incorrect results.

The [`ConcurrencyControl`](https://docs.deephaven.io/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.ConcurrencyControl) interface provides the [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) method for [`Filter`](../../reference/query-language/types/Filter.md) ([`where`](../../reference/table-operations/filter/where.md#run-a-filter-serially)) and [`Selectable`](../../reference/query-language/types/Selectable.md) ([`update`](../../reference/table-operations/select/update.md#run-an-update-serially) and [`select`](../../reference/table-operations/select/select.md)).

> [!IMPORTANT]
> You cannot use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) with [`view`](../../reference/table-operations/select/view.md) or [`update_view`](../../reference/table-operations/select/update-view.md). These operations compute values on demand, when a cell is read, so they cannot guarantee processing order. Use [`select`](../../reference/table-operations/select/select.md) or [`update`](../../reference/table-operations/select/update.md) instead when you need [serial execution](#serial-execution).

#### Example: a counter needs serialization

Consider a function that keeps a counter in global state:

```python skip-test
from deephaven import empty_table

counter = 0


def get_and_increment_counter() -> int:
    global counter
    ret = counter
    counter += 1
    return ret


t = empty_table(5_000_000).update("ID = get_and_increment_counter()")
```

On a free-threaded Python build, Deephaven splits this column across cores, and several threads read and update `counter` at the same time. This doesn't throw an error. Instead, it silently produces wrong values. The exact values vary from run to run. The table below is written out by hand to show one possible result:

| ID |
| -- |
| 0  |
| 1  |
| 1  |
| 4  |
| 3  |

Notice the duplicate value (two rows got `1`) and the out-of-order values (`4` before `3`).

To fix this, create a [`Selectable`](../../reference/query-language/types/Selectable.md) and apply [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial):

```python order=result
from deephaven.table import Selectable
from deephaven import empty_table

counter = 0


def get_and_increment_counter() -> int:
    global counter
    ret = counter
    counter += 1
    return ret


# Force serial execution - rows processed one at a time, in order
col = Selectable.parse("ID = get_and_increment_counter()").with_serial()
result = empty_table(5_000_000).update(col)
```

When a [`Selectable`](../../reference/query-language/types/Selectable.md) is serial, Deephaven evaluates every row in order, from the lowest row key to the highest, and never runs the column concurrently with itself. That protects state that only this column uses. If another column uses the same state, add a [Barrier](#barriers) as well. [Barriers](#barriers) only order columns and filters within one operation, so if another table's formulas use the same state, make the shared code itself thread-safe, for example by protecting it with a lock.

#### Serial filters

Deephaven parallelizes string-based filters in [`where`](../../reference/table-operations/filter/where.md) by default. When a filter has stateful side effects, construct a [`Filter`](../../reference/query-language/types/Filter.md) object and mark it serial. The example below shows the syntax with simple null-check filters, which would not need it in practice:

```python order=result
from deephaven import empty_table
from deephaven.filters import is_null, not_

# Create filters with serial evaluation
filter1 = is_null("X").with_serial()
filter2 = not_(is_null("Y")).with_serial()

result = (
    empty_table(1000)
    .update(["X = i % 5 == 0 ? null : i", "Y = i % 7 == 0 ? null : i"])
    .where([filter1, filter2])
)
```

When a [`Filter`](../../reference/query-language/types/Filter.md) is serial, Deephaven evaluates every input row in order, keeps the filter in its place among the other filters, and runs its side effects one at a time.

Partitioned sources need extra care. A table read from a directory of Parquet files or from an Iceberg table has partitioning columns, whose values identify each partition. Deephaven normally applies a filter on those columns to whole partitions before it reads any data. It skips that shortcut when the filter is serial, when any earlier filter in the argument list is serial, and in the other cases the linked section lists. See [Filter on partitioning columns](../../how-to-guides/predicate-pushdown.md#filter-on-partitioning-columns).

> [!WARNING]
> When Deephaven cannot apply a filter on partitioning columns to whole partitions first, that filter does not skip any partitions. It evaluates the filter on the rows of the partitions that other filters on partitioning columns leave in, instead of once per partition. On a large partitioned source, that can be much slower. Mark a filter on partitioning columns serial only when its evaluation order matters.

### Barriers

Use [Barriers](#barriers) when one column must finish all its rows before another column begins. For example:

- Column `A` fills a dictionary that column `B` reads from.
- Column `A` computes a running total that column `B` normalizes against.
- Column `A` assigns sequential IDs that column `B` continues from.

A [`Barrier`](../../reference/query-language/types/Barrier.md) is an ordering dependency between two columns:

- One column **declares** the [Barrier](../../reference/query-language/types/Barrier.md). It runs first.
- Another column **respects** the [Barrier](../../reference/query-language/types/Barrier.md). It waits.

[Barrier](../../reference/query-language/types/Barrier.md) rules:

- The declaring column finishes all of its rows before the respecting column starts.
- Only one column can declare a given [Barrier](../../reference/query-language/types/Barrier.md). Any number of columns can respect it.
- The declaring column must come before the respecting columns in the argument list. Respecting a [Barrier](../../reference/query-language/types/Barrier.md) that no earlier column declared is an error.
- A [Barrier](../../reference/query-language/types/Barrier.md) only orders columns and filters within one operation. It cannot order work across tables.

#### Example: extending the counter with a Barrier

This example builds on the [counter example](#example-a-counter-needs-serialization). Two columns share the counter. Column `A` should assign IDs 0–9, and column `B` should continue from 10–19. Without a [Barrier](../../reference/query-language/types/Barrier.md), Deephaven does not promise which column runs first, so the two ranges could interleave or overlap instead of landing as two clean blocks. With a [Barrier](../../reference/query-language/types/Barrier.md), column `A` runs first and takes 0–9, then column `B` starts where `A` left off and takes 10–19:

```python order=t
from deephaven.concurrency_control import Barrier
from deephaven.table import Selectable
from deephaven import empty_table

counter = 0


def get_and_increment_counter() -> int:
    global counter
    ret = counter
    counter += 1
    return ret


barrier = Barrier()

# Column A: serial (protect counter) + declares barrier (must finish first)
col_a = (
    Selectable.parse("A = get_and_increment_counter()")
    .with_serial()
    .with_declared_barriers(barrier)
)

# Column B: serial (protect counter) + respects barrier (waits for A)
col_b = (
    Selectable.parse("B = get_and_increment_counter()")
    .with_serial()
    .with_respected_barriers(barrier)
)

t = empty_table(10).update([col_a, col_b])
```

Column `A` gets values 0–9. Column `B` gets values 10–19. Without the [Barrier](../../reference/query-language/types/Barrier.md), nothing guarantees that `A` finishes before `B` starts, so the two ranges could interleave.

> [!IMPORTANT]
> [Barriers](#barriers) don't make a column execute serially. If your formula has shared mutable state, you typically need both controls. [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) orders the rows within a column, and a [Barrier](../../reference/query-language/types/Barrier.md) orders the columns relative to each other.

Both columns need [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) here because both change the shared `counter`. A respecting column that only reads what the declaring column wrote does not need [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial). The [Barrier](../../reference/query-language/types/Barrier.md) alone guarantees that the write finished first.

#### Multiple Barriers

You can create multiple [Barriers](#barriers) when columns have different dependencies. Each [Barrier](../../reference/query-language/types/Barrier.md) is an independent constraint:

```python order=t
from deephaven.concurrency_control import Barrier
from deephaven.table import Selectable
from deephaven import empty_table

barrier_a = Barrier()
barrier_b = Barrier()

# Column A declares barrier_a
col_a = Selectable.parse("A = i * 2").with_declared_barriers(barrier_a)

# Column B declares barrier_b
col_b = Selectable.parse("B = i * 3").with_declared_barriers(barrier_b)

# Column C respects BOTH barriers — waits for A and B to finish
col_c = Selectable.parse("C = i * 4").with_respected_barriers([barrier_a, barrier_b])

# Column D respects only barrier_a — waits for A, but not B
col_d = Selectable.parse("D = i * 5").with_respected_barriers(barrier_a)

t = empty_table(10).update([col_a, col_b, col_c, col_d])
```

Execution order:

- `A` and `B` can run in parallel. Neither depends on the other.
- `D` starts after `A` finishes. It does not wait for `B`.
- `C` starts after both `A` and `B` finish.

#### Barriers on filters

[Barriers](#barriers) work the same way for [`Filter`](../../reference/query-language/types/Filter.md) objects in [`where`](../../reference/table-operations/filter/where.md) operations. Use them when one filter has side effects that another filter depends on. This is uncommon. Most filters are stateless and do not need [Barriers](#barriers).

#### Implicit Barriers

An implicit [Barrier](../../reference/query-language/types/Barrier.md) is a [Barrier](../../reference/query-language/types/Barrier.md) that Deephaven adds for you.

When implicit [Barriers](#barriers) are turned on (see [Configuration](#configuration)):

- Every [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) column in a [`select`](../../reference/table-operations/select/select.md) or [`update`](../../reference/table-operations/select/update.md) waits for every earlier [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) column in the same operation to finish.
- Each serial column acts as if it declared a [Barrier](../../reference/query-language/types/Barrier.md) that every later serial column respects.
- You get that ordering without creating any [Barrier](../../reference/query-language/types/Barrier.md) objects.

They are off by default, unless [`QueryTable.statelessSelectByDefault`](../query-table-configuration.md#stateless-by-default) is `false`. When they are off:

- Serial columns only order their own rows.
- Two serial columns in the same [`update`](../../reference/table-operations/select/update.md) can still run at the same time.
- You add an explicit [Barrier](../../reference/query-language/types/Barrier.md) when one must finish before the other.

Turn them on when many serial columns share state and you would otherwise add a [Barrier](../../reference/query-language/types/Barrier.md) between every pair. See [Configuration](#configuration).

## Configuration

Parallelization is enabled by default with reasonable settings. The properties below change those settings. The linked page for each property describes it in full and explains how to set it.

| Property                                                                                                             | Default                                | What it controls                                                                                                                                                                                                                                          |
| -------------------------------------------------------------------------------------------------------------------- | -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`OperationInitializationThreadPool.threads`](../../reference/community-questions/manage-thread-pool-size.md)        | All CPU cores                          | Number of threads that compute a new table's initial result.                                                                                                                                                                                              |
| [`PeriodicUpdateGraph.updateThreads`](../../reference/community-questions/manage-thread-pool-size.md)                | All CPU cores                          | Number of threads that process updates to live tables.                                                                                                                                                                                                    |
| [`QueryTable.minimumParallelSelectRows`](../query-table-configuration.md#parallel-processing-with-select-and-update) | 4,194,304                              | Minimum rows to process before [`select`](../../reference/table-operations/select/select.md) and [`update`](../../reference/table-operations/select/update.md) split them across cores. Does not apply to a column whose result is a `Table` or `RowSet`. |
| [`QueryTable.parallelWhereRowsPerSegment`](../query-table-configuration.md#parallel-processing-with-where)           | 65,536                                 | Rows per segment when [`where`](../../reference/table-operations/filter/where.md) splits its work. Splitting starts at twice this many rows plus 2.                                                                                                       |
| [`QueryTable.parallelSort`](../query-table-configuration.md#sorting)                                                 | `true`                                 | Whether [`sort`](../../reference/table-operations/sort/sort.md) may run in parallel.                                                                                                                                                                      |
| [`QueryTable.minimumParallelSortRows`](../query-table-configuration.md#sorting)                                      | 1,048,576                              | Minimum rows before [`sort`](../../reference/table-operations/sort/sort.md) runs in parallel.                                                                                                                                                             |
| [`QueryTable.statelessSelectByDefault`](../query-table-configuration.md#stateless-by-default)                        | `true`                                 | Whether formulas are assumed safe to run in parallel unless marked serial.                                                                                                                                                                                |
| [`QueryTable.statelessFiltersByDefault`](../query-table-configuration.md#stateless-by-default)                       | `true`                                 | Whether filters are assumed safe to run in parallel unless marked serial.                                                                                                                                                                                 |
| [`QueryTable.serialSelectImplicitBarriers`](../query-table-configuration.md#stateless-by-default)                    | Opposite of `statelessSelectByDefault` | Whether each serial column in a [`select`](../../reference/table-operations/select/select.md) or [`update`](../../reference/table-operations/select/update.md) waits for the earlier serial columns. See [Implicit Barriers](#implicit-barriers).         |

## Key takeaways

By default, Deephaven runs independent tables and columns concurrently, and it splits the rows of a column or filter input across cores when the column or input is large enough. On a non-free-threaded Python build, it does not split Python-backed columns or filters. Most code works without changes.

- Deephaven assumes all formulas are safe to run in parallel by default.
- Use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) when a formula has side effects, depends on row order, or calls functions that are not thread-safe.
- [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) works with [`select`](../../reference/table-operations/select/select.md) and [`update`](../../reference/table-operations/select/update.md) on a [`Selectable`](../../reference/query-language/types/Selectable.md), and [`with_serial`](../../reference/query-language/types/Filter.md#with_serial) works with [`where`](../../reference/table-operations/filter/where.md) and [`where_one_of`](../../reference/table-operations/filter/where-one-of.md) on a [`Filter`](../../reference/query-language/types/Filter.md). [`view`](../../reference/table-operations/select/view.md) and [`update_view`](../../reference/table-operations/select/update-view.md) compute values when they are read, so they do not support it.
- [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) only orders rows within one column. It does not order columns relative to each other.
- Use [Barriers](#barriers) when one column must finish before another column starts.
- When several columns share state, use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) and [Barriers](#barriers) together.
- When several tables share state, make the shared code itself thread-safe, for example with a lock.

## Related documentation

- [Run stateful formulas and filters safely](../../how-to-guides/performance/run-stateful-queries-safely.md)
- [Query Parallelization (Crash Course)](../../getting-started/crash-course/parallelization.md)
- [Update graph (table dependencies)](../dag.md)
- [Multithreading: Synchronization, locks, and snapshots](./engine-locking.md)
- [Query table configuration](../query-table-configuration.md)
- [Selectable](../../reference/query-language/types/Selectable.md)
- [Filter](../../reference/query-language/types/Filter.md)
- [Barrier](../../reference/query-language/types/Barrier.md)
- [ConcurrencyControl](../../reference/query-language/types/ConcurrencyControl.md)
- [ConcurrencyControl Pydoc](https://docs.deephaven.io/core/pydoc/code/deephaven.concurrency_control.html#deephaven.concurrency_control.ConcurrencyControl)
