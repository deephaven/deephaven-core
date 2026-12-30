---
title: Filter
---

A [`Filter`](/core/pydoc/code/deephaven.filters.html) is an object that represents a filter condition. [`where`](../../table-operations/filter/where.md) accepts condition strings, `Filter` objects, or a list of either.

## When a string is enough

Most conditions are strings, such as `"Price > 100"` in `where("Price > 100")`, and need no `Filter` object. To filter by the values in another table, use [`where_in`](../../table-operations/filter/where-in.md) or [`where_not_in`](../../table-operations/filter/where-not-in.md). To keep rows that match any one of several strings, use [`where_one_of`](../../table-operations/filter/where-one-of.md).

Create a `Filter` object when you need to do one of these:

- [Combine conditions with OR or NOT in code](#combine-filters-with-boolean-logic).
- [Evaluate rows one at a time](#with_serial), because the condition changes shared state or depends on row order. Deephaven can split a large filter across CPU cores, which can give such a condition wrong results. A filter that calls Python is split only on a [free-threaded Python build](../../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading).
- [Guarantee that one filter runs before another](#with_declared_barriers-and-with_respected_barriers).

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

On its own, this filter does the same thing as `source.where("X > 5")`.

### Combine filters with boolean logic

[`where`](../../table-operations/filter/where.md) keeps a row only if every condition you give it is true. For OR and NOT, a string can use `||` and `!`. To build the same logic from separate conditions in code, use [`or_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_) and [`not_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.not_), which return a new `Filter`. [`and_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.and_) does the same for AND.

```python order=source,outer_rows,middle_rows
from deephaven.filters import Filter, not_, or_
from deephaven import empty_table

source = empty_table(20).update(["X = i", "Y = 20 - i"])

# Rows near either end of the table
ends = or_([Filter.from_("X < 5"), Filter.from_("Y < 5")])

outer_rows = source.where(ends)
middle_rows = source.where(not_(ends))
```

## Methods

`Filter` implements [`ConcurrencyControl`](./ConcurrencyControl.md), so it has the three methods that control how Deephaven evaluates it.

### `with_serial`

[`with_serial`](./ConcurrencyControl.md#with_serial) returns a filter that Deephaven evaluates one row at a time, in row set order (ascending row key). No other filter in the same [`where`](../../table-operations/filter/where.md) call is reordered across it. [Filter evaluation order](../../table-operations/filter/where.md#control-filter-evaluation-order) has the full rules.

This condition changes a counter, so it is marked serial. The table is too small to be split on any build, so the output would be the same without [`with_serial`](./ConcurrencyControl.md#with_serial).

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

Each of the 100 rows is checked once, so `rows_checked` is 100.

### `with_declared_barriers` and `with_respected_barriers`

Deephaven can move a later filter ahead of an earlier one, for example through [predicate pushdown](../../../how-to-guides/predicate-pushdown.md). A [Barrier](./Barrier.md) prevents this: the filter that respects it waits until the declaring filter has checked its rows. Declare it on the filter that goes first with [`with_declared_barriers`](./ConcurrencyControl.md#with_declared_barriers), and respect it on the filter that waits with [`with_respected_barriers`](./ConcurrencyControl.md#with_respected_barriers). The declaring filter must come first in the [`where`](../../table-operations/filter/where.md) call.

```python syntax
from deephaven.concurrency_control import Barrier
from deephaven.filters import Filter

barrier = Barrier()
first = Filter.from_("check_value(X)").with_declared_barriers(barrier)
second = Filter.from_("X < 50").with_respected_barriers(barrier)
result = source.where([first, second])
```

[Barrier](./Barrier.md) lists the full rules.

## Filter functions

The [`deephaven.filters`](/core/pydoc/code/deephaven.filters.html) module creates these filters:

| Function                                                                                                                                                                                                                                                                                                                                                                                                                           | Description                                                                                                                                                                                                                                                                                      |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [`Filter.from_(conditions)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter.from_)                                                                                                                                                                                                                                                                                                                               | Creates filters from one or more condition strings. Returns one `Filter` for a single string and a list for several strings.                                                                                                                                                                     |
| [`is_null(col)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.is_null)                                                                                                                                                                                                                                                                                                                                                | True if the column value is null                                                                                                                                                                                                                                                                 |
| [`is_not_null(col)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.is_not_null)                                                                                                                                                                                                                                                                                                                                        | True if the column value is not null                                                                                                                                                                                                                                                             |
| [`not_(filter_)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.not_)                                                                                                                                                                                                                                                                                                                                                  | Logical NOT                                                                                                                                                                                                                                                                                      |
| [`Filter.not_()`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter.not_)                                                                                                                                                                                                                                                                                                                                           | Instance method that returns the logical NOT of this filter                                                                                                                                                                                                                                      |
| [`and_(filters)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.and_)                                                                                                                                                                                                                                                                                                                                                  | Logical AND of multiple filters                                                                                                                                                                                                                                                                  |
| [`or_(filters)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_)                                                                                                                                                                                                                                                                                                                                                    | Logical OR of multiple filters                                                                                                                                                                                                                                                                   |
| [`in_(col, values)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.in_)                                                                                                                                                                                                                                                                                                                                                | True if the column value is in the given values                                                                                                                                                                                                                                                  |
| [`pattern(mode, col, regex, invert_pattern=False)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.pattern)                                                                                                                                                                                                                                                                                                             | Regular-expression match that never matches null. `invert_pattern` selects the values that do not match. `mode` is a [`PatternMode`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.PatternMode): `PatternMode.MATCHES` for the whole value or `PatternMode.FIND` for any subsequence |
| [`eq`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.eq), [`ne`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.ne), [`lt`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.lt), [`le`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.le), [`gt`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.gt), [`ge`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.ge) | Comparison filters, such as `eq(ColumnName("X"), 5)`                                                                                                                                                                                                                                             |
| [`incremental_release(initial_rows, increment)`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.incremental_release)                                                                                                                                                                                                                                                                                                    | Progressively releases rows from a static or add-only table                                                                                                                                                                                                                                      |

In the comparison filters, a bare string is a literal value. Use [`ColumnName`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.ColumnName) to refer to a column.

## Related documentation

- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Predicate pushdown](../../../how-to-guides/predicate-pushdown.md)
- [Selectable](./Selectable.md)
- [Barrier](./Barrier.md)
- [ConcurrencyControl](./ConcurrencyControl.md)
- [`empty_table`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [`where_in`](../../table-operations/filter/where-in.md)
- [`where_not_in`](../../table-operations/filter/where-not-in.md)
- [`where_one_of`](../../table-operations/filter/where-one-of.md)
- [Filter Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.Filter)
