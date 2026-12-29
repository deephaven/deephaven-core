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

Formulas for filtering as a list of [Strings](../../query-language/types/strings.md), or [`Filter`](../../query-language/types/Filter.md) objects, such as a serial filter or one that declares or respects [Barriers](../../query-language/types/Barrier.md).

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

The following returns rows where `Color` is `blue` or `Number` is greater than 3.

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


result = source.where_one_of(filters=["Color = `blue`", "Number > 3"])
```

The following shows how to apply a custom function as a filter. The function call must be explicitly cast to a `(boolean)`. The cast is required whenever the engine cannot statically determine the function's return type, as with `my_filter`, which has no return type hint. A function annotated `-> bool` does not need the cast.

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

- A **stateless** filter is one that Deephaven assumes is safe to evaluate in parallel. By default, a conditional formula filter is stateless, except as the last item below describes for Python. [Stateless by default](../../../conceptual/query-table-configuration.md#stateless-by-default) describes the setting.
- A **stateful** filter is one that Deephaven does not assume is safe to evaluate in parallel. These filters are stateful:
  - A filter marked serial with [`with_serial`](../../query-language/types/Filter.md#with_serial).
  - A conditional formula filter, when [stateless by default](../../../conceptual/query-table-configuration.md#stateless-by-default) is turned off.
  - On a Python build that is not [free-threaded](../../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading), a conditional formula filter that calls a Python function or uses Python objects.

A [match filter](../../../how-to-guides/use-filters.md#match-filters) that Deephaven evaluates directly stays stateless regardless of the [stateless by default](../../../conceptual/query-table-configuration.md#stateless-by-default) setting.

Deephaven applies these rules:

1. A stateful filter keeps its position in the argument list. Reordering never crosses it. The one exception applies to stateful filters that are not serial: Deephaven can run a filter on partitioning columns ahead of them, as described under [Filters on partitioning columns](#filter-on-partitioning-columns).
2. Within a run of consecutive stateless filters, Deephaven orders the filters by these rules, in priority order:
   - A filter that respects a [Barrier](../../query-language/types/Barrier.md) runs after the filter that declares it.
   - Filters whose data source supports [predicate pushdown](../../../how-to-guides/predicate-pushdown.md) run in order of estimated cost, cheaper first, ahead of filters without that support.
   - Filters that tie keep their relative argument order.

To guarantee a specific order, use [`with_serial`](../../query-language/types/Filter.md#with_serial) or [Barriers](../../query-language/types/Barrier.md).

When `where` runs on a partitioned source, Deephaven runs filters on partitioning columns first where it can, so their position in the argument list rarely matters. The section on partitioning columns below describes when it cannot. Listing [match filters](../../../how-to-guides/use-filters.md#match-filters) before conditional filters is worthwhile: a match filter that Deephaven evaluates directly does not compile or call a formula, and each later filter evaluates only the rows that earlier filters keep.

## Run a filter serially

By default, Deephaven parallelizes the evaluation of a single filter by splitting its rows across CPU cores. Mark a filter serial with [`with_serial`](../../query-language/types/Filter.md#with_serial) when it has side effects or depends on row order. Deephaven then evaluates that filter's rows one at a time in row set order, which is ascending row key.

Parallel evaluation applies only to large inputs. A filter becomes eligible when more than about 131,072 rows reach it. The count includes only the rows that survive earlier filters, not the size of the source table. [Parallel processing with `where`](../../../conceptual/query-table-configuration.md#parallel-processing-with-where) describes the threshold and how refreshing tables count rows.

A filter that calls a Python function also needs a [free-threaded](../../../conceptual/query-engine/parallelization.md#python-formulas-and-free-threading) Python build to run in parallel. On a non-free-threaded build, Deephaven never splits such a filter across cores.

Parallel eligibility is not an order guarantee. Only [`with_serial`](../../query-language/types/Filter.md#with_serial) promises row set order.

The following example counts the rows a filter evaluates, which is a side effect, so the filter is marked serial. The example uses 100 rows for clarity.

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
f = Filter.from_("check_value(X)").with_serial()
result = source.where(f)
```

The serial filter evaluates each of the 100 rows exactly once, one at a time, so `rows_checked` is 100 after the `where` call.

See [Parallelization](../../../conceptual/query-engine/parallelization.md) for more details.

## Filter on partitioning columns

A partitioned source, such as a directory of [Parquet](../../../how-to-guides/data-import-export/parquet-import.md) files or an [Iceberg](../../../how-to-guides/data-import-export/iceberg.md) table, has partitioning columns whose values identify each partition. Deephaven can apply a filter that uses only partitioning columns to whole partitions before it reads any data. It evaluates the filter once per partition instead of once per row, and runs it ahead of the other filters, so whole partitions are skipped.

Deephaven applies such a filter this way even when [stateless by default](../../../conceptual/query-table-configuration.md#stateless-by-default) is turned off. For example, with stateless by default turned off, `Date = today()` is stateful, but Deephaven still evaluates it early, partition by partition.

Deephaven does not apply a filter on partitioning columns this way in these cases:

- The filter is marked serial with [`with_serial`](../../query-language/types/Filter.md#with_serial), or any filter before it in the argument list is. From the first serial filter on, Deephaven evaluates that filter and every later one on the table's rows instead of on whole partitions.
- The filter respects a [Barrier](../../query-language/types/Barrier.md) declared by a filter that is not applied this way.
- The filter's results can change over time (a refreshing filter).

In these cases Deephaven does not use that filter to skip partitions. It evaluates the filter on the rows of the partitions that other filters on partitioning columns leave in. On a large partitioned source, that can be much slower. Mark a filter on partitioning columns serial only when the order in which it is evaluated matters.

Row variables and column arrays have a wider effect. If any filter in a `where` call uses [row variables](../../query-language/variables/special-variables.md) such as `i`, `ii`, or `k`, or [column arrays](../../../conceptual/arrays-vs-vectors.md), Deephaven applies every filter in that call to the table's rows, so none of them skips partitions. To keep skipping partitions, filter on the partitioning columns in an earlier `where` call. The row variables then number only the rows that remain.

## Related documentation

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
