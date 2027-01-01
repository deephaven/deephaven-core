---
title: where
---

The [`where`](#syntax) method filters rows of data from the source table.

> [!NOTE]
> The engine does not guarantee that it evaluates filters in argument order. See [Filter evaluation order](#control-filter-evaluation-order) for the order it uses and how to guarantee a specific one.

## Syntax

```python syntax
table.where(filters: str | Filter | Sequence[str] | Sequence[Filter] | None = None) -> Table
```

## Parameters

<ParamTable>
<Param name="filters" type="str | Filter | Sequence[str] | Sequence[Filter] | None" optional>

One or more filter conditions, each given as a [string](../../query-language/types/strings.md) or a [`Filter`](../../query-language/types/Filter.md) object, such as a serial filter or one that declares or respects [Barriers](../../query-language/types/Barrier.md). The result keeps only the rows that pass every filter. The default, `None`, returns all rows.

</Param>
</ParamTable>

## Returns

A new table with only the rows meeting the filter criteria in the column(s) of the source table.

## Examples

The following example returns rows where `Color` is `blue`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        int_col("Number", [NULL_INT, 2, 1, NULL_INT, 4, 5, 3]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
        int_col("Code", [12, 14, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)


result = source.where(filters=["Color = `blue`"])
```

The following example returns rows where `Number` is greater than 3.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        int_col("Number", [NULL_INT, 2, 1, NULL_INT, 4, 5, 3]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
        int_col("Code", [12, 14, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)

result = source.where(filters=["Number > 3"])
```

The following returns rows where `Color` is `blue` and `Number` is greater than 2.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        int_col("Number", [NULL_INT, 2, 1, NULL_INT, 4, 5, 3]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
        int_col("Code", [12, 14, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)
result = source.where(filters=["Color = `blue`", "Number > 2"])
```

The following returns rows where `Color` is `blue` or `Number` is greater than 3. [`or_`](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_) combines the two conditions into one filter. [`where_one_of`](./where-one-of.md) is a shorthand for the same operation.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col, int_col
from deephaven.constants import NULL_INT
from deephaven.filters import or_

source = new_table(
    [
        string_col("Letter", ["A", "C", "F", "B", "E", "D", "A"]),
        int_col("Number", [NULL_INT, 2, 1, NULL_INT, 4, 5, 3]),
        string_col(
            "Color", ["red", "blue", "orange", "purple", "yellow", "pink", "blue"]
        ),
        int_col("Code", [12, 14, 11, NULL_INT, 16, 14, NULL_INT]),
    ]
)


result = source.where(filters=or_(["Color = `blue`", "Number > 3"]))
```

The following example applies a custom function as a filter. The function call must be explicitly cast to a `(boolean)`. The cast is required whenever the engine cannot statically determine the function's return type, as with `my_filter`, which has no return type hint. A function annotated `-> bool` does not need the cast.

```python order=source,result_filtered,result_not_filtered
from deephaven import new_table
from deephaven.column import int_col


def my_filter(int_):
    return int_ <= 4


source = new_table([int_col("IntegerColumn", [1, 2, 3, 4, 5, 6, 7, 8])])

result_filtered = source.where(filters=["(boolean)my_filter(IntegerColumn)"])
result_not_filtered = source.where(filters=["!((boolean)my_filter(IntegerColumn))"])
```

## Control filter evaluation order

When [`where`](#syntax) receives several filters, Deephaven evaluates them one after another, and each filter evaluates only the rows that passed the filters before it. Deephaven parallelizes within a single filter by splitting that filter's rows across threads. It does not run different filters at the same time.

The order of the filters depends on whether each one is stateless or stateful:

- A **stateless** filter is one that Deephaven assumes is safe to evaluate in parallel. By default, a conditional formula filter, which tests rows with a boolean expression such as `Number % 2 == 0`, is stateless, except as the last item below describes for Python. [Stateless by default](../../../conceptual/query-table-configuration.md#stateless-by-default) describes the setting.
- A **stateful** filter is one that Deephaven does not assume is safe to evaluate in parallel. These filters are stateful:
  - A filter marked serial with [`with_serial`](../../query-language/types/Filter.md#with_serial).
  - A conditional formula filter, when [stateless by default](../../../conceptual/query-table-configuration.md#stateless-by-default) is turned off.
  - On a Python build that is not [free-threaded](../../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading), a conditional formula filter that calls a Python function or uses Python objects.

A [match filter](../../../how-to-guides/use-filters.md#match-filters) that Deephaven evaluates directly stays stateless regardless of the [stateless by default](../../../conceptual/query-table-configuration.md#stateless-by-default) setting.

Deephaven applies these rules:

1. A stateful filter keeps its position in the argument list. Reordering never crosses it. The one exception applies to stateful filters that are not serial: Deephaven can run a filter on partitioning columns ahead of them, as described under [Filter on partitioning columns](../../../how-to-guides/predicate-pushdown.md#filter-on-partitioning-columns).
2. Within a run of consecutive stateless filters, Deephaven orders the filters by these rules, in priority order:
   - A filter that respects a [Barrier](../../query-language/types/Barrier.md) runs after the filter that declares it.
   - Filters whose data source supports [predicate pushdown](../../../how-to-guides/predicate-pushdown.md) run in order of estimated cost, cheaper first, ahead of filters without that support.
   - Filters that tie keep their relative argument order.

To guarantee a specific order, use [`with_serial`](../../query-language/types/Filter.md#with_serial) or [Barriers](../../query-language/types/Barrier.md).

When `where` runs on a partitioned source, Deephaven runs filters on partitioning columns first where it can, so their position in the argument list rarely matters. [Filter on partitioning columns](../../../how-to-guides/predicate-pushdown.md#filter-on-partitioning-columns) describes when it cannot, and how Deephaven skips whole partitions. Listing [match filters](../../../how-to-guides/use-filters.md#match-filters) before conditional formula filters is worthwhile: match filters are usually cheaper, and they leave fewer rows for the formulas to test.

## Run a filter serially

Mark a filter serial with [`with_serial`](../../query-language/types/Filter.md#with_serial) when it has side effects or depends on row order. Deephaven then evaluates that filter's rows one at a time in row set order, which is ascending row key. Without it, Deephaven can split a large filter across CPU cores, as [Parallel processing with `where`](../../../conceptual/query-table-configuration.md#parallel-processing-with-where) describes. [`with_serial`](../../query-language/types/Filter.md#with_serial) has an example, and [Parallelization](../../../conceptual/query-engine/parallelization.md) has more details.

## Related documentation

- [Predicate pushdown](../../../how-to-guides/predicate-pushdown.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Filter table data](../../../how-to-guides/use-filters.md)
- [Parallelization](../../../conceptual/query-engine/parallelization.md)
- [Filter](../../query-language/types/Filter.md)
- [`where_one_of`](./where-one-of.md)
- [`where_in`](./where-in.md)
- [`where_not_in`](./where-not-in.md)
- [equals](../../query-language/match-filters/equals.md)
- [`icase in`](../../query-language/match-filters/icase-in.md)
- [`icase not in`](../../query-language/match-filters/icase-not-in.md)
- [`in`](../../query-language/match-filters/in.md)
- [not equals (`!=`)](../../query-language/match-filters/not-equals.md)
- [`not in`](../../query-language/match-filters/not-in.md)
- [Javadoc](https://deephaven.io/core/javadoc/io/deephaven/api/TableOperations.html#where(java.lang.String...))
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.where)
- [`or_` Pydoc](/core/pydoc/code/deephaven.filters.html#deephaven.filters.or_)
