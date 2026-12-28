---
title: Filter
---

A [`Filter`](/core/pydoc/code/deephaven.filters.html) is an object that represents a filter condition. You can pass a `Filter` to [`where`](../../table-operations/filter/where.md) anywhere you would pass a condition string.

## When a string is enough

Most filters are plain strings, such as `where("Price > 100")`, and need no `Filter` object. Filtering by the values in another table needs none either: use [`where_in`](../../table-operations/filter/where-in.md) or [`where_not_in`](../../table-operations/filter/where-not-in.md).

Deephaven can check rows in [parallel](../../../conceptual/query-engine/parallelization.md). A condition that changes variables, writes to files, or depends on row order can then give wrong results, so [make it serial](#with_serial). A condition that calls Python runs in parallel only on a [free-threaded Python build](../../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading).

Create a `Filter` object when you need to do one of these:

- [Build a condition in code](#create-a-filter), such as from a list assembled at run time.
- [Evaluate rows one at a time](#with_serial), because the condition changes shared state or depends on row order.
- [Run one filter before another](#with_declared_barriers-and-with_respected_barriers).

## Create a Filter

### From a condition string

[`Filter.from_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter.from_) takes the same condition strings that [`where`](../../table-operations/filter/where.md) accepts, such as `"X > 5"`. It returns one `Filter` for a single string and a list for several.

```python order=source,result
from deephaven.filters import Filter
from deephaven import empty_table

source = empty_table(10).update("X = i")

my_filter = Filter.from_("X > 5")
result = source.where(my_filter)
```

On its own, this filter does the same thing as `source.where("X > 5")`. A `Filter` object matters once you combine it with others or add a control method.

### Combine filters with boolean logic

A string can already combine tests with `&&` and `||`. When your code builds the conditions, combine `Filter` objects instead. [`and_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.and_), [`or_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_), and [`not_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.not_) each return a new `Filter`.

```python order=source,result
from deephaven.filters import Filter, is_null, not_, and_, or_
from deephaven import empty_table

source = empty_table(20).update(["X = i", "Y = 20 - i"])

null_filter = is_null("X")
not_null_filter = not_(is_null("Y"))
and_filter = and_([Filter.from_("X > 5"), Filter.from_("Y < 10")])
or_filter = or_([Filter.from_("X > 5"), Filter.from_("Y < 10")])
result = source.where(or_filter)
```

## Methods

`Filter` implements [`ConcurrencyControl`](./ConcurrencyControl.md), so it has the three methods that control how Deephaven evaluates it.

### `with_serial`

[`with_serial`](./ConcurrencyControl.md#with_serial) returns a serial filter. Deephaven evaluates its rows one at a time, in row set order. It also keeps its place in a [`where`](../../table-operations/filter/where.md) call: no other filter is reordered across it, except a filter on [partitioning columns](../../table-operations/filter/where.md#filter-on-partitioning-columns). See [Filter evaluation order](../../table-operations/filter/where.md#control-filter-evaluation-order).

This condition counts the rows it checks, so it must be serial:

```python order=source,result
from deephaven.filters import Filter
from deephaven import empty_table

rows_checked = 0


def check_value(x) -> bool:
    global rows_checked
    rows_checked += 1  # Side effect: modifies external state
    return x > 5


source = empty_table(100).update("X = i")

# Use with_serial because the filter has side effects
my_filter = Filter.from_("check_value(X)").with_serial()
result = source.where(my_filter)
```

Each of the 100 rows is checked exactly once, so `rows_checked` is 100.

### `with_declared_barriers` and `with_respected_barriers`

A [Barrier](./Barrier.md) makes one filter finish all of its rows before another starts. Declare it on the filter that goes first with [`with_declared_barriers`](./ConcurrencyControl.md#with_declared_barriers), and add it to the filter that waits with [`with_respected_barriers`](./ConcurrencyControl.md#with_respected_barriers). [Barrier](./Barrier.md) has a worked example.

## Filter functions

The [`deephaven.filters`](/core/pydoc/code/deephaven.filters.html) module creates these filters:

| Function                                                                                                                                                                                                                                                                                                                                                                                                                           | Description                                                                                                                                                                                                                               |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`Filter.from_(conditions)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter.from_)                                                                                                                                                                                                                                                                                                                               | Creates filters from one or more condition strings. Returns one `Filter` for a single string and a list for several strings.                                                                                                              |
| [`Filter.not_()`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter.not_)                                                                                                                                                                                                                                                                                                                                           | Instance method that returns the logical NOT of this filter                                                                                                                                                                               |
| [`is_null(col)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.is_null)                                                                                                                                                                                                                                                                                                                                                | True if the column value is null                                                                                                                                                                                                          |
| [`is_not_null(col)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.is_not_null)                                                                                                                                                                                                                                                                                                                                        | True if the column value is not null                                                                                                                                                                                                      |
| [`not_(filter_)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.not_)                                                                                                                                                                                                                                                                                                                                                  | Logical NOT                                                                                                                                                                                                                               |
| [`and_(filters)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.and_)                                                                                                                                                                                                                                                                                                                                                  | Logical AND of multiple filters                                                                                                                                                                                                           |
| [`or_(filters)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_)                                                                                                                                                                                                                                                                                                                                                    | Logical OR of multiple filters                                                                                                                                                                                                            |
| [`in_(col, values)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.in_)                                                                                                                                                                                                                                                                                                                                                | True if the column value is in the given values                                                                                                                                                                                           |
| [`pattern(mode, col, regex, invert_pattern=False)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.pattern)                                                                                                                                                                                                                                                                                                             | Regular-expression match that never matches null. `mode` is a [`PatternMode`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.PatternMode): `PatternMode.MATCHES` for the whole value or `PatternMode.FIND` for any subsequence |
| [`eq`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.eq), [`ne`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.ne), [`lt`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.lt), [`le`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.le), [`gt`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.gt), [`ge`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.ge) | Comparison filters, such as `eq(ColumnName("X"), 5)`                                                                                                                                                                                      |
| [`incremental_release(initial_rows, increment)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release)                                                                                                                                                                                                                                                                                                    | Progressively releases rows from an add-only table                                                                                                                                                                                        |

In the comparison filters, a bare string is a literal value. Use [`ColumnName`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.ColumnName) to refer to a column.

## Related documentation

- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Selectable](./Selectable.md)
- [Barrier](./Barrier.md)
- [ConcurrencyControl](./ConcurrencyControl.md)
- [`where`](../../table-operations/filter/where.md)
- [`where_in`](../../table-operations/filter/where-in.md)
- [`where_not_in`](../../table-operations/filter/where-not-in.md)
- [Filter Pydoc](/core/pydoc/code/deephaven.filters.html)
