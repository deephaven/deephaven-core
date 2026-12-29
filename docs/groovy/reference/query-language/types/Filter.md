---
title: Filter
---

A [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) is an object that represents a filter condition. [`where`](../../table-operations/filter/where.md) accepts either condition strings or a single `Filter`. To apply several `Filter` objects, combine them with [`Filter.and`](/core/javadoc/io/deephaven/api/filter/Filter.html).

## When a string is enough

Most conditions are strings, such as `"Price > 100"` in `where("Price > 100")`, and need no `Filter` object. To filter by the values in another table, use [`whereIn`](../../table-operations/filter/where-in.md) or [`whereNotIn`](../../table-operations/filter/where-not-in.md).

Create a `Filter` object when you need to do one of these:

- [Combine conditions with OR or NOT in code](#combine-filters-with-boolean-logic).
- [Evaluate rows one at a time](#withserial), because the condition changes shared state or depends on row order. Deephaven can split a large filter across CPU cores, which can give such a condition wrong results.
- [Guarantee that one filter runs before another](#withdeclaredbarriers-and-withrespectedbarriers).

## Create a Filter

### From a condition string

[`Filter.from`](/core/javadoc/io/deephaven/api/filter/Filter.html) takes condition strings, the same kind that [`where`](../../table-operations/filter/where.md) accepts, such as `"X > 5"`. It returns a collection, so `[0]` selects a single filter.

```groovy order=source,result
import io.deephaven.api.filter.Filter

source = emptyTable(10).update("X = i")

// Filter.from() returns a collection; use [0] to get the single filter
myFilter = Filter.from("X > 5")[0]
result = source.where(myFilter)
```

On its own, this filter does the same thing as `source.where("X > 5")`.

### Combine filters with boolean logic

[`where`](../../table-operations/filter/where.md) keeps a row only if every condition you give it is true. For OR and NOT, a string can use `||` and `!`. To build the same logic from separate conditions in code, use [`Filter.or`](/core/javadoc/io/deephaven/api/filter/Filter.html) and [`Filter.not`](/core/javadoc/io/deephaven/api/filter/Filter.html), which return a new `Filter`. [`Filter.and`](/core/javadoc/io/deephaven/api/filter/Filter.html) does the same for AND.

```groovy order=source,outerRows,middleRows
import io.deephaven.api.filter.Filter

source = emptyTable(20).update("X = i", "Y = 20 - i")

// Rows near either end of the table
ends = Filter.or(Filter.from("X < 5", "Y < 5"))

outerRows = source.where(ends)
middleRows = source.where(Filter.not(ends))
```

## Methods

`Filter` implements [`ConcurrencyControl`](./ConcurrencyControl.md), so it has the three methods that control how Deephaven evaluates it.

### `withSerial`

[`withSerial`](./ConcurrencyControl.md#withserial) returns a filter that Deephaven evaluates one row at a time, in row set order (ascending row key). No other filter in the same [`where`](../../table-operations/filter/where.md) call is reordered across it. [Filter evaluation order](../../table-operations/filter/where.md#control-filter-evaluation-order) has the full rules.

This condition changes a counter, so it is marked serial. The table is small to keep the example short: a table this size is not split across cores even without [`withSerial`](./ConcurrencyControl.md#withserial).

```groovy order=source,result
import io.deephaven.api.filter.Filter

rowsChecked = [0] as int[]

checkValue = { int x ->
    rowsChecked[0]++  // Side effect: modifies external state
    return x > 5
}

source = emptyTable(100).update("X = i")

// Use withSerial because the filter has side effects
myFilter = Filter.from("(boolean)checkValue(X)")[0].withSerial()
result = source.where(myFilter)
```

Each of the 100 rows is checked once, so `rowsChecked[0]` is 100. The `(boolean)` cast is required because the engine cannot infer the return type of a closure.

### `withDeclaredBarriers` and `withRespectedBarriers`

Deephaven can move a later filter ahead of an earlier one, for example through [predicate pushdown](../../../how-to-guides/predicate-pushdown.md). A [Barrier](./Barrier.md) prevents this: the filter that respects it waits until the declaring filter has checked its rows. Declare it on the filter that goes first with [`withDeclaredBarriers`](./ConcurrencyControl.md#withdeclaredbarriers), and respect it on the filter that waits with [`withRespectedBarriers`](./ConcurrencyControl.md#withrespectedbarriers). The declaring filter must come first in the [`where`](../../table-operations/filter/where.md) call.

```groovy syntax
barrier = new Object()
first = Filter.from("(boolean)checkValue(X)")[0].withDeclaredBarriers(barrier)
second = Filter.from("X < 50")[0].withRespectedBarriers(barrier)
result = source.where(Filter.and(first, second))
```

[Barrier](./Barrier.md) lists the full rules.

## Filter functions

The [`Filter`](/core/javadoc/io/deephaven/api/filter/Filter.html) interface has factory methods for common conditions. Comparison, `in`, and pattern filters come from [`FilterComparison`](/core/javadoc/io/deephaven/api/filter/FilterComparison.html), [`FilterIn`](/core/javadoc/io/deephaven/api/filter/FilterIn.html), and [`FilterPattern`](/core/javadoc/io/deephaven/api/filter/FilterPattern.html).

| Function                                                                                                                                           | Description                                                                                                                          |
| -------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| [`Filter.from(condition)`](/core/javadoc/io/deephaven/api/filter/Filter.html)                                                                      | Creates filters from condition strings                                                                                               |
| [`Filter.and(filters)`](/core/javadoc/io/deephaven/api/filter/Filter.html)                                                                         | Logical AND of multiple filters                                                                                                      |
| [`Filter.or(filters)`](/core/javadoc/io/deephaven/api/filter/Filter.html)                                                                          | Logical OR of multiple filters                                                                                                       |
| [`Filter.isNull(expression)`](/core/javadoc/io/deephaven/api/filter/Filter.html#isNull(io.deephaven.api.expression.Expression))                    | True if the expression is null                                                                                                       |
| [`Filter.isNotNull(expression)`](/core/javadoc/io/deephaven/api/filter/Filter.html#isNotNull(io.deephaven.api.expression.Expression))              | True if the expression is not null                                                                                                   |
| [`Filter.not(filter)`](/core/javadoc/io/deephaven/api/filter/Filter.html#not(F))                                                                   | Logical NOT                                                                                                                          |
| [`Filter.isNaN(expression)`](/core/javadoc/io/deephaven/api/filter/Filter.html#isNaN(io.deephaven.api.expression.Expression))                      | True if the expression is NaN                                                                                                        |
| [`Filter.isNotNaN(expression)`](/core/javadoc/io/deephaven/api/filter/Filter.html#isNotNaN(io.deephaven.api.expression.Expression))                | True if the expression is not NaN                                                                                                    |
| [`Filter.isTrue(expression)`](/core/javadoc/io/deephaven/api/filter/Filter.html#isTrue(io.deephaven.api.expression.Expression))                    | True if the boolean expression is true                                                                                               |
| [`Filter.isFalse(expression)`](/core/javadoc/io/deephaven/api/filter/Filter.html#isFalse(io.deephaven.api.expression.Expression))                  | True if the boolean expression is false                                                                                              |
| [`Filter.ofTrue()`](/core/javadoc/io/deephaven/api/filter/Filter.html#ofTrue())                                                                    | Always true (matches every row)                                                                                                      |
| [`Filter.ofFalse()`](/core/javadoc/io/deephaven/api/filter/Filter.html#ofFalse())                                                                  | Always false (matches no rows)                                                                                                       |
| [`FilterComparison.eq(lhs, rhs)`](/core/javadoc/io/deephaven/api/filter/FilterComparison.html) and the `neq`, `lt`, `leq`, `gt`, and `geq` methods | Comparison filters                                                                                                                   |
| [`FilterIn.of(expression, values)`](/core/javadoc/io/deephaven/api/filter/FilterIn.html)                                                           | True if the expression equals one of the values                                                                                      |
| [`FilterPattern.of(expression, pattern, mode, invertPattern)`](/core/javadoc/io/deephaven/api/filter/FilterPattern.html)                           | Regular-expression match that never matches null, in `MATCHES` or `FIND` mode. `invertPattern` selects the values that do not match. |

Most of these methods take expressions, not strings. Use [`ColumnName.of("X")`](/core/javadoc/io/deephaven/api/ColumnName.html) for a column and [`Literal.of(5)`](/core/javadoc/io/deephaven/api/literal/Literal.html) for a value, as in `FilterComparison.gt(ColumnName.of("X"), Literal.of(5))`.

## Related documentation

- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Predicate pushdown](../../../how-to-guides/predicate-pushdown.md)
- [Selectable](./Selectable.md)
- [Barrier](./Barrier.md)
- [ConcurrencyControl](./ConcurrencyControl.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`update`](../../table-operations/select/update.md)
- [`where`](../../table-operations/filter/where.md)
- [`whereIn`](../../table-operations/filter/where-in.md)
- [`whereNotIn`](../../table-operations/filter/where-not-in.md)
- [Filter Javadoc](/core/javadoc/io/deephaven/api/filter/Filter.html)
