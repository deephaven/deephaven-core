---
title: Query Parallelization
---

Modern computers have multiple processor cores ("cores" for short) that can work simultaneously. **Parallelization** splits a calculation into parts and runs those parts on different cores at the same time. Deephaven parallelizes queries automatically, which makes them faster, although the actual speedup depends on the workload and scheduling overhead, not just the number of cores.

> [!TIP]
> **Most queries benefit from parallelization automatically.** You don't need to do anything special. This guide explains how parallelization works and covers the uncommon situations where you need to force a formula to run serially.

## How parallelization works

Deephaven distributes work across cores in three ways:

1. **Concurrent table updates**: When multiple tables depend on the same live source, Deephaven's update graph can update them at the same time on different cores as new data arrives.
2. **Concurrent row calculations**: When computing values for a single table, Deephaven divides the rows among cores so each core handles a portion.
3. **Concurrent column calculations**: When you compute multiple columns in the same operation, Deephaven can calculate independent columns simultaneously.

The examples on this page use small tables so you can read the output. Deephaven only splits one column's rows across cores once there are at least about four million rows to process, but separate tables and separate columns can run at the same time at any size.

### Concurrent table updates

When one table feeds into several downstream tables, Deephaven's update graph can update those downstream tables concurrently as new data arrives. In this example, `trades` feeds into three separate tables using [`where`](../../reference/table-operations/filter/where.md), [`agg_by`](../../reference/table-operations/group-and-aggregate/aggBy.md), and [`tail`](../../reference/table-operations/filter/tail.md):

```python test-set=parallel ticking-table order=null
from deephaven import time_table, agg

# Create a table with rows arriving at one-second intervals
trades = time_table("PT1s").update(
    [
        "Symbol = `SYM` + (int)(i % 5)",
        "Price = 100 + randomGaussian(0, 10)",
        "Volume = randomInt(100, 10000)",
    ]
)

# These three tables can update at the same time, on different cores, as new data arrives
high_value = trades.where("Price * Volume > 500000")
by_symbol = trades.agg_by([agg.sum_("TotalVolume = Volume")], "Symbol")
recent = trades.tail(100)
```

When new data arrives in `trades`, Deephaven's update graph makes `high_value`, `by_symbol`, and `recent` eligible to update concurrently.

### Concurrent row calculations

Within a single table, Deephaven splits the data into chunks and processes the chunks in parallel:

```python test-set=parallel order=large_table
from deephaven import empty_table

large_table = empty_table(100).update(
    ["Price = i * 0.01", "Quantity = i % 1000", "Total = Price * Quantity"]
)
```

Despite its name, `large_table` has only 100 rows so you can read the output. That is far below the threshold, so Deephaven computes each column on one core. With tens of millions of rows and four cores, Deephaven divides each column's rows into four groups and computes them at the same time, so the work finishes sooner than on one core.

### Concurrent column calculations

When you compute multiple columns in the same operation, Deephaven can also calculate independent columns at the same time:

```python test-set=parallel order=source
from deephaven import empty_table

source = empty_table(10).update(["A = i * 2", "B = i + 10"])
```

Since `A` and `B` don't depend on each other, Deephaven can compute them on different cores simultaneously.

## When it works

Parallelization produces correct results when each row can be computed independently. This means the formula for row 50 doesn't need to know anything about row 49 or row 51. It only uses values from its own row.

Formulas like these are **stateless**, so they're safe to parallelize. For example:

**Column arithmetic**:

```python test-set=safe order=source
from deephaven import empty_table

source = empty_table(100).update(
    ["A = i * 2", "B = i + 10", "C = A * B", "D = sqrt(C)"]
)
```

**String operations**:

```python test-set=safe order=source
from deephaven import empty_table

source = empty_table(100).update(
    [
        "FirstName = `User` + i",
        "LastName = `Name` + (i % 10)",
        "FullName = FirstName + ' ' + LastName",
    ]
)
```

**Conditional logic**:

```python test-set=safe order=source
from deephaven import empty_table

source = empty_table(100).update(
    [
        "Value = i * 3.14",
        "Category = Value > 100 ? `High` : `Low`",
        "Tier = Value > 200 ? 1 : (Value > 100 ? 2 : 3)",
    ]
)
```

**Built-in functions**:

```python test-set=safe order=source,result
from deephaven import empty_table

source = empty_table(100).update("Timestamp = '2024-01-01T00:00:00 ET' + 'PT1m' * i")

result = source.update(
    [
        "Hour = hourOfDay(Timestamp, 'ET', false)",
        "Day = dayOfMonth(Timestamp, 'ET')",
        "NextDay = Timestamp + 'P1D'",
    ]
)
```

All of these examples share the same property: each row's result depends only on values in that same row. It doesn't matter whether row 50 is computed before or after row 49, or whether they're computed on the same core or different cores. The results are identical either way.

## When it breaks

Parallelization can produce incorrect results when a row's calculation changes shared state or depends on the order in which rows are processed. Two common cases:

- **Shared state**: The formula modifies a variable that other rows use, or reads one that other rows modify. When multiple cores access the same variable simultaneously, they can overwrite each other's changes.
- **Row ordering**: The formula assumes rows are processed in a specific order (e.g., row 1 before row 2). With parallelization, row 2 might be processed before row 1, or both might be processed at the same time.

### Example: a broken counter

Consider a function that counts how many times it has been called:

```python syntax
from deephaven import empty_table

counter = 0


def get_next_id() -> int:
    global counter
    counter += 1
    return counter


# INCORRECT on a free-threaded Python build: parallel execution can corrupt the counter
result = empty_table(5_000_000).update("ID = get_next_id()")
```

The intent is for each row to get a unique ID: 1, 2, 3, and so on. On a free-threaded Python build with a table of at least about four million rows, Deephaven can split this column across cores, so several cores can call `get_next_id` at the same time. This doesn't throw an error. Instead, it can silently produce wrong values. The table below is written out by hand to show one possible result. Your values will differ:

| ID |
| -- |
| 1  |
| 2  |
| 2  |
| 4  |
| 5  |
| 5  |
| 7  |

On a free-threaded build, two cores might simultaneously read `counter = 5`, both add 1 to get 6, and both return 6. The result: duplicate IDs and skipped numbers. On a non-free-threaded Python build, Deephaven doesn't split a Python-backed column calculation across cores, so this single column doesn't race. The [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) method guarantees sequential, in-order evaluation on any build.

### The fix: force sequential processing with `with_serial`

The [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) method tells Deephaven to process a formula serially. The formula never runs concurrently with itself, and its rows are evaluated one at a time, in order. (When a ticking table updates, Deephaven processes modified rows before added rows.) For example:

```python test-set=serial order=result
from deephaven import empty_table
from deephaven.table import Selectable

counter = 0


def get_next_id() -> int:
    global counter
    counter += 1
    return counter


# Force sequential processing for this formula
col = Selectable.parse("ID = get_next_id()").with_serial()
result = empty_table(100).update(col)
```

> [!NOTE]
> With only 100 rows, this example wouldn't show the race even without [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial). Use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) whenever one formula depends on shared state or row order, regardless of table size. Parallelization isn't the only way execution order can vary, and [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) is what guarantees this formula's rows are processed one at a time, in order.

[`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) works with [`update`](../../reference/table-operations/select/update.md) and [`select`](../../reference/table-operations/select/select.md). Filters have their own [`with_serial`](../../reference/query-language/types/Filter.md#with_serial) for [`where`](../../reference/table-operations/filter/where.md). [`view`](../../reference/table-operations/select/view.md) and [`update_view`](../../reference/table-operations/select/update-view.md) compute values when they're read, so they don't support it.

**Trade-off**: Sequential processing forgoes the speedup of running rows concurrently across cores, so it's slower than parallel processing. Only use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) when your formula requires it for correctness.

### Example: two columns sharing a counter

[`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) keeps one column from running concurrently with itself, but it doesn't order two columns relative to each other. If columns `A` and `B` both draw from the same counter, their values can interleave. A [Barrier](../../reference/query-language/types/Barrier.md) fixes that: the column that declares the [Barrier](../../reference/query-language/types/Barrier.md) finishes all its rows before any column that respects it starts. Here `A` takes the IDs 0 to 9 and `B` continues with 10 to 19:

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

In the output, `A` holds 0 through 9 and `B` holds 10 through 19, so the two ranges land as clean blocks. Without the [Barrier](../../reference/query-language/types/Barrier.md), nothing decides which column claims the lower values, so the two ranges could interleave.

[Barrier](../../reference/query-language/types/Barrier.md) only orders columns within one operation. If several tables use the same state, [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) and [Barriers](../../conceptual/query-engine/parallelization.md#barriers) can't coordinate them, so make the shared code itself thread-safe (for example, protect it with a lock).

## Key takeaways

- Deephaven assumes formulas are safe to run in parallel by default. This is fast but requires stateless code.
- Shared state or row-order dependencies can cause silent errors with parallelization. On a non-free-threaded Python build, Deephaven doesn't split a Python-backed column across cores, but separate columns and tables can still run at the same time and race on shared state.
- Use [`with_serial`](../../reference/query-language/types/Selectable.md#with_serial) when one formula updates shared state or needs its rows processed in order. When several columns share state, you also need [Barriers](../../conceptual/query-engine/parallelization.md#barriers); when several tables do, the shared code must be thread-safe.

Most queries just work. If your formulas use only column values and built-in functions, parallelization handles everything automatically, with no extra code required.

For more detail, including [Barriers](../../conceptual/query-engine/parallelization.md#barriers) and other concurrency-control tools, see [query parallelization](../../conceptual/query-engine/parallelization.md).

Next, [Recipes, not loops!](./vectorization-vs-loops.md) explains why Deephaven queries describe calculations as column formulas rather than loops over rows.
