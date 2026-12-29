---
title: Data indexes
---

> [!IMPORTANT]
> This feature is experimental. The API and performance characteristics are subject to change.

This guide covers data indexes: what they are, how to create and use them, and how they can improve query performance.

A data index maps key values in one or more key columns to the [row sets](../conceptual/table-update-model.md#describing-table-updates) that contain them. Every data index is backed by a table that stores the [row sets](../conceptual/table-update-model.md#describing-table-updates) in a column called `dh_row_set`. Many table operations use a data index if one is present. Data indexes help in two ways:

- They let [filters](./use-filters.md), [exact and relational joins](./joins-exact-relational.md), [as-of and range joins](./joins-timeseries-range.md), [sorts](./sort.md), and [aggregations](../conceptual/aggregations.md) look up each key's rows in the index instead of reading the key columns of every row.
- They let several operations share the work of grouping a table's rows by key. Without an index, each [join](#join) or [aggregation](../conceptual/aggregations.md) on a table repeats that grouping. With a data index, those operations can start from the index instead, which can make them faster and use less memory.

Data indexes work on ticking data too. On a [refreshing](../conceptual/table-types.md) table, whose rows can change while a query runs, the index updates as those rows change. Some operations, such as [`where`](../reference/table-operations/filter/where.md) and [sorts](#sort), use an index only when they first process the table and handle later updates without it.

An index can also make a query slower. See [Performance](#performance) for when an index helps.

## Create a data index

Create a data index from a source table and one or more key columns with [`data_index`](../reference/engine/data-index.md):

```python test-set=1 order=source
from deephaven.experimental.data_index import data_index
from deephaven import empty_table

source = empty_table(10).update("X = i")
source_index = data_index(source, ["X"])
```

You don't need to keep a variable that refers to the index. The table keeps the index that [`data_index`](../reference/engine/data-index.md) creates until you remove it with [`remove_data_index`](../reference/engine/remove-data-index.md). On a [refreshing](../conceptual/table-types.md) table, the index keeps updating until every [liveness scope](../conceptual/liveness-scope-concept.md) and table operation that manages it releases it. The liveness scope that is open when you create or retrieve the index manages it, and so does a table operation that uses it, such as a refreshing [`where_in`](../reference/table-operations/filter/where-in.md).

> [!IMPORTANT]
> If the table has no index on those key columns, [`data_index`](../reference/engine/data-index.md) computes one before it returns it: it builds the index's backing [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) of unique keys and their [row sets](../conceptual/table-update-model.md#describing-table-updates). On a large table, this takes time. If the table already has an index on those key columns, [`data_index`](../reference/engine/data-index.md) returns that index instead of computing a new one.

### View an index's contents

To see an index's contents, retrieve its backing table with the [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) property:

```python test-set=1 order=result
result = source_index.table
```

The `source` table in the above example doesn't create a very interesting data index. Each key value in `X` only appears once. The following example better illustrates a data index:

```python order=source_index,source
from deephaven.experimental.data_index import data_index
from deephaven import empty_table

source = empty_table(10).update("X = 100 + i % 5")
index = data_index(source, ["X"])
source_index = index.table
```

In `source`, the value `100` in column `X` appears in rows 0 and 5. The value `101` appears in rows 1 and 6, `102` in rows 2 and 7, and so on. Each row of the index holds one key value and, in `dh_row_set`, the rows of `source` where that key value appears. Let's look at an example with more than one key column:

```python order=source_index,source
from deephaven.experimental.data_index import data_index
from deephaven import empty_table

source = empty_table(20).update(["X = i % 4", "Y = i % 2"])
index = data_index(source, ["X", "Y"])
source_index = index.table
```

There are only four unique keys in `X` and `Y` together. The resultant column `dh_row_set` shows the [row sets](../conceptual/table-update-model.md#describing-table-updates) in which each unique key appears.

In the previous examples, the key values repeat in a fixed pattern, so the [row sets](../conceptual/table-update-model.md#describing-table-updates) do too: key `100` appears in every fifth row. Key values in real data rarely follow a pattern like this, so don't assume that the rows for a key are evenly spaced or next to each other. In the following example, each row gets a random key:

```python order=result,source_index,source
from deephaven.experimental.data_index import data_index
from deephaven import empty_table

source = empty_table(25).update(
    ["Key = 100 + randomInt(0, 4)", "Value = randomDouble(0, 100)"]
)

index = data_index(source, ["Key"])
source_index = index.table

result = source_index.where("Key in 100, 102")
```

Each [row set](../conceptual/table-update-model.md#describing-table-updates) in `source_index` now holds an irregular set of row keys, which change every time the example runs. Because the index is backed by an ordinary table, you can query it like any other table. In this example, `result` [filters](./use-filters.md) it to show only the [row sets](../conceptual/table-update-model.md#describing-table-updates) for keys `100` and `102`.

## Retrieve and verify a data index

You can check for or retrieve a data index with two functions:

- [`has_data_index`](../reference/engine/has-data-index.md): Returns a boolean indicating whether a data index exists for the table and the given key column(s).
- [`data_index`](../reference/engine/data-index.md): Returns the existing data index when called with `create_if_absent=False`, or `None` if no usable index exists. With that argument, it never creates an index.

The following example creates a data index on `Key1` and `Key3`, then uses [`has_data_index`](../reference/engine/has-data-index.md) to check which key column combinations have an index. Finally, it tries to retrieve an index on `Key2` without creating one. No such index exists, so the result is `None`.

```python order=:log,source
from deephaven.experimental.data_index import data_index, has_data_index
from deephaven import empty_table

source = empty_table(100).update(
    [
        "Timestamp = '2024-04-25T12:00:00Z' + (ii * 1_000_000)",
        "Key1 = ii % 8",
        "Key2 = ii % 11",
        "Key3 = ii % 19",
        "Value = -ii",
    ]
)

index_1_3 = data_index(source, ["Key1", "Key3"])

has_index_1 = has_data_index(source, ["Key1"])
has_index_2_3 = has_data_index(source, ["Key2", "Key3"])
has_index_1_3 = has_data_index(source, ["Key1", "Key3"])

print(f"There is a data index for source on Key 1: {has_index_1}")
print(f"There is a data index for source on Keys 2 and 3: {has_index_2_3}")
print(f"There is a data index for source on Keys 1 and 3: {has_index_1_3}")

index_2 = data_index(source, ["Key2"], create_if_absent=False)

# Retrieving without creating returns None, and no index is created
print(f"Retrieved index for Key 2: {index_2}")

has_index_2 = has_data_index(source, ["Key2"])

print(f"There is a data index for source on Key 2: {has_index_2}")
```

## Usage in queries

You don't pass a data index to a table operation. If a table has a data index that an operation can use, the engine finds it and uses it, except in the cases described in the sections below and under [Performance](#performance). The following table operations can use data indexes:

- [Filter](./use-filters.md):
  - [`where`](../reference/table-operations/filter/where.md)
  - [`where_in`](../reference/table-operations/filter/where-in.md)
  - [`where_not_in`](../reference/table-operations/filter/where-not-in.md)
- Join ([exact and relational](./joins-exact-relational.md), [as-of and range](./joins-timeseries-range.md)):
  - [`exact_join`](../reference/table-operations/join/exact-join.md)
  - [`natural_join`](../reference/table-operations/join/natural-join.md)
  - [`aj`](../reference/table-operations/join/aj.md)
  - [`raj`](../reference/table-operations/join/raj.md)
  - [`range_join`](../reference/table-operations/join/range-join.md)
  - [`full_outer_join`](../reference/table-operations/join/full-outer-join.md)
- [Sort](./sort.md):
  - [`sort`](../reference/table-operations/sort/sort.md)
  - [`sort_descending`](../reference/table-operations/sort/sort-descending.md)
- [Group and aggregate](../conceptual/aggregations.md):
  - [Dedicated aggregations](./dedicated-aggregations.md) such as [`sum_by`](../reference/table-operations/group-and-aggregate/sumBy.md) and [`count_by`](../reference/table-operations/group-and-aggregate/countBy.md)
  - [`agg_by`](../reference/table-operations/group-and-aggregate/aggBy.md)
  - [`partition_by`](../reference/table-operations/group-and-aggregate/partitionBy.md)
  - [`partitioned_agg_by`](../reference/table-operations/group-and-aggregate/partitionedAggBy.md)
- [Update by](./rolling-aggregations.md):
  - [`update_by`](../reference/table-operations/update-by-operations/updateBy.md)
- [Select](./use-select-view-update.md):
  - [`select_distinct`](../reference/table-operations/select/select-distinct.md)
- [Hierarchical tables](../conceptual/hierarchical-tables.md):
  - [`rollup`](../reference/table-operations/create/rollup.md)
  - [`tree`](../reference/table-operations/create/tree.md)

Whether an operation can use a [`DataIndex`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex) depends on the index's key columns:

- [Aggregations](../conceptual/aggregations.md) and [`select_distinct`](../reference/table-operations/select/select-distinct.md) use an index only when its key columns exactly match the operation's key columns. [`partition_by`](../reference/table-operations/group-and-aggregate/partitionBy.md), [`partitioned_agg_by`](../reference/table-operations/group-and-aggregate/partitionedAggBy.md), [`update_by`](../reference/table-operations/update-by-operations/updateBy.md), [`rollup`](../reference/table-operations/create/rollup.md), and [`tree`](../reference/table-operations/create/tree.md) group rows the same way as an [aggregation](../conceptual/aggregations.md), so the same rule applies to them. For example, an [aggregation](../conceptual/aggregations.md) by column `X` does not use an index on columns `X` and `Y`.
- [Joins that can use an index](#join) use an index only when its key columns exactly match the join's key columns. For [as-of joins](#as-of-join) and [`range_join`](../reference/table-operations/join/range-join.md), those are the join's exact-match columns.
- [`where`](../reference/table-operations/filter/where.md) can use an index whose key columns include the filtered column.
- [`where_in`](../reference/table-operations/filter/where-in.md) and [`where_not_in`](../reference/table-operations/filter/where-not-in.md) can use an index on the filtered table that covers all or some of the key columns. They can also use an index on the set table, which holds the values to match, when the index's key columns exactly match the columns being matched.
- [Sorts](./sort.md) can use an index on all of the sort columns, or an index on the leading sort columns.

The sections below give details for [filters](#filter), [joins](#join), [sorts](#sort), and [aggregations](#aggregate).

The code blocks in the following subsections use these tables:

```python test-set=2 order=source,source_right,source_right_distinct
from deephaven.experimental.data_index import data_index, has_data_index
from deephaven import empty_table
from deephaven import agg

source = empty_table(100_000).update(
    [
        "Timestamp = '2024-04-25T12:00:00Z' + (ii * 1_000_000)",
        "Key1 = ii % 11",
        "Key2 = ii % 47",
        "Key3 = ii % 499",
        "Value = ii",
    ]
)

source_right = empty_table(400).update(
    [
        "Timestamp = '2024-04-25T12:00:00Z' + (ii * 1_000_000)",
        "Key1 = ii % 11",
        "Key2 = ii % 43",
        "Value = ii / 2",
    ]
)

source_right_distinct = source_right.select_distinct(["Key1", "Key2"])
```

### Filter

The engine uses single- and multi-column indexes to speed up most [filter](./use-filters.md) types, not only exact matches, through the [predicate pushdown](./predicate-pushdown.md) framework. Three rules decide whether [`where`](../reference/table-operations/filter/where.md) uses an index:

- The index's key columns must include the filtered column. For example, an index on `Key1` and `Key2` can speed up a [filter](./use-filters.md) on `Key1`.
- On average, each key value must appear in many of the rows being filtered. [Predicate pushdown](./predicate-pushdown.md) gives the exact threshold.
- The index must already be computed, because [`where`](../reference/table-operations/filter/where.md) never computes one itself. [`data_index`](../reference/engine/data-index.md) computes the index before it returns, so [`where`](../reference/table-operations/filter/where.md) can use the index right away. Indexes saved in Parquet files follow different rules. See [Persist data indexes with Parquet](#persist-data-indexes-with-parquet).

On a [refreshing](../conceptual/table-types.md) table, [`where`](../reference/table-operations/filter/where.md) uses an index only when it first filters the table. It filters the rows of later updates without the index.

The following [filters](./use-filters.md) can use the index created at the top of the code block:

```python test-set=2 order=result_k1,result_k1_in
source_k1_index = data_index(source, ["Key1"])

result_k1 = source.where("Key1 = 7")
result_k1_in = source.where("Key1 in 2, 4, 6, 8")
```

The results are the same with or without the index. The index changes only how the engine finds the matching rows.

The following example can only use the index for the first [filter](./use-filters.md), because no index on `source` includes `Key2`:

```python test-set=2 order=result_k1_k2
source_k1_index = data_index(source, ["Key1"])

result_k1_k2 = source.where(["Key1 = 7", "Key2 = 11"])
```

[`where_in`](../reference/table-operations/filter/where-in.md) and [`where_not_in`](../reference/table-operations/filter/where-not-in.md) filter one table by the values in another table, called the set table. For these methods, the engine looks for a data index on the table being filtered:

- It prefers an index on all of the key columns, but it also uses an index on some of them.
- It computes the index if nothing has computed it yet. [`where`](../reference/table-operations/filter/where.md) never does this.
- It uses the index only when, on average, each key value appears in many of the rows being filtered. The same rule applies to [`where`](../reference/table-operations/filter/where.md).

These methods can also use an index on the set table if the index's key columns exactly match the columns being matched. With that index, the engine reads each distinct key once instead of every row of the set table.

Both [filters](./use-filters.md) in the following example can use `source_k1_k2_index`:

```python test-set=2 order=result_where_in,result_where_not_in
source_k1_k2_index = data_index(source, ["Key1", "Key2"])

result_where_in = source.where_in(source_right_distinct, cols=["Key1", "Key2"])
result_where_not_in = source.where_not_in(source_right_distinct, cols=["Key1", "Key2"])
```

### Join

Each method for [exact and relational joins](./joins-exact-relational.md) and [as-of and range joins](./joins-timeseries-range.md) can use a left table index, a right table index, both, or neither:

| Method                                                                     | Can use left table index? | Can use right table index? |
| -------------------------------------------------------------------------- | ------------------------- | -------------------------- |
| [`exact_join`](../reference/table-operations/join/exact-join.md)           | :white_check_mark:        | :no_entry_sign:            |
| [`natural_join`](../reference/table-operations/join/natural-join.md)       | :white_check_mark:        | :no_entry_sign:            |
| [`aj`](../reference/table-operations/join/aj.md)                           | :white_check_mark:        | :white_check_mark:         |
| [`raj`](../reference/table-operations/join/raj.md)                         | :white_check_mark:        | :white_check_mark:         |
| [`join`](../reference/table-operations/join/join.md)                       | :no_entry_sign:           | :no_entry_sign:            |
| [`left_outer_join`](../reference/table-operations/join/left-outer-join.md) | :no_entry_sign:           | :no_entry_sign:            |
| [`full_outer_join`](../reference/table-operations/join/full-outer-join.md) | :white_check_mark:        | :white_check_mark:         |
| [`multi_join`](../reference/table-operations/join/multi-join.md)           | :no_entry_sign:           | :no_entry_sign:            |
| [`range_join`](../reference/table-operations/join/range-join.md)           | :white_check_mark:        | :no_entry_sign:            |

[`full_outer_join`](../reference/table-operations/join/full-outer-join.md) starts with a [`left_outer_join`](../reference/table-operations/join/left-outer-join.md), which can't use indexes. It uses indexes only through the two other operations it is built from:

- A [`select_distinct`](../reference/table-operations/select/select-distinct.md) on the left table.
- A [`natural_join`](../reference/table-operations/join/natural-join.md) with the right table as its left table and those distinct keys as its right table.

The comparison table marks [`natural_join`](../reference/table-operations/join/natural-join.md) as unable to use a right table index because it never reads the right table's rows through one. [Natural join](#natural-join) describes the one case where it looks at a right table index.

#### Natural join

Without data indexes, a [`natural_join`](../reference/table-operations/join/natural-join.md) reads the key values of every row in the left table and hashes them to match each row with the right table. If the left table has a data index on the join keys, the engine can read the index instead. The index has one row per unique key, so reading it can be faster than scanning every row of the left table.

Whether the engine uses each index depends on whether the tables are [refreshing](../conceptual/table-types.md), on the type of the key columns, on the sizes of the tables and the index, and on the join's `type`, a [`NaturalJoinType`](/core/pydoc/code/deephaven.table.html#deephaven.table.NaturalJoinType):

- **Left table index:** The engine checks these rules in order and follows the first one that applies:
  1. If the right table is [static](../conceptual/table-types.md) and the join has a single `Boolean`, `byte`, `char`, or `short` key column, the engine matches keys without hashing and doesn't use the index.
  2. If either table is [refreshing](../conceptual/table-types.md), the engine uses the index.
  3. If `type` is `ERROR_ON_DUPLICATE` (the default) or `EXACTLY_ONE_MATCH`, the engine uses the index only if it has no more rows than the right table.
  4. If `type` is `FIRST_MATCH` or `LAST_MATCH`, the engine uses the index if it has fewer rows than the right table. If the right table also has an index on the join keys, the engine uses the left table's index when it has no more rows than the right table's index.
- **Right table index:** With the default `type` or `EXACTLY_ONE_MATCH`, the engine never uses it. With `FIRST_MATCH` or `LAST_MATCH`, the engine reads the right table's index only to plan the join. It never reads the right table's rows through it.

The following example creates an index on `Key1` and `Key2` for both `source` and `source_right`, then joins the tables with [`natural_join`](../reference/table-operations/join/natural-join.md). The engine decides whether to use each index as follows:

- The join uses the default `type`, so the engine ignores the right table's index, `source_right_k1_k2_index`.
- The left table's index, `source_k1_k2_index`, matches the join keys, so the engine compares its size with the size of `source_right`.
- `source_k1_k2_index` has 517 rows and `source_right` has 400. Both tables are [static](../conceptual/table-types.md), so the join reads `source` directly instead of using the index.

```python test-set=2 order=result_natural_joined
source_k1_k2_index = data_index(source, ["Key1", "Key2"])
source_right_k1_k2_index = data_index(source_right, ["Key1", "Key2"])

result_natural_joined = source.natural_join(
    source_right, on=["Key1", "Key2"], joins=["RhsValue = Value"]
)
```

#### As-of join

Data indexes can speed up the exact match in an [`aj`](../reference/table-operations/join/aj.md) or an [`raj`](../reference/table-operations/join/raj.md), because the engine no longer has to group each table's rows by key. The following example can use both indexes, because their key column matches the join's exact-match column:

```python test-set=2 order=result_as_of_joined
source_k1_index = data_index(source, ["Key1"])
source_right_k1_index = data_index(source_right, ["Key1"])

result_as_of_joined = source.aj(
    source_right,
    on=["Key1", "Timestamp >= Timestamp"],
    joins=["RhsValue = Value", "RhsTimestamp = Timestamp"],
)
```

### Sort

[Sort](../reference/table-operations/sort/sort.md) operations can use both full and partial indexes. The key columns of either kind can be in any order.

- A full index matches all sort columns. The engine only needs to sort the index rows.
- A partial index matches the leading sort columns: the first sort column, or the first few. The engine sorts the index rows, then sorts the rows for each key by the remaining sort columns.

When more than one index applies, the engine prefers the one that matches the most leading sort columns. Two limits apply:

- By default, the engine doesn't use an index whose key values cover fewer than four rows each, on average, because sorting the table directly is faster. In that case, the engine can use an index on fewer leading sort columns instead.
- On a [refreshing](../conceptual/table-types.md) table, the index speeds up only the initial [sort](../reference/table-operations/sort/sort.md). The engine sorts later updates without it.

The following [`sort_descending`](../reference/table-operations/sort/sort-descending.md) operation uses the index because the index's key columns match the sort columns, even though the operation lists them in a different order:

```python test-set=2 order=result_sorted_k2_k1
source_k1_k2_index = data_index(source, ["Key1", "Key2"])

result_sorted_k2_k1 = source.sort_descending(order_by=["Key2", "Key1"])
```

The following [sort](../reference/table-operations/sort/sort.md) operation uses a partial index on `Key1`, the first sort column:

```python test-set=2 order=result_sorted_k1_k3
source_k1_index = data_index(source, ["Key1"])

result_sorted_k1_k3 = source.sort(order_by=["Key1", "Key3"])
```

The following [sort](../reference/table-operations/sort/sort.md) operation does not use any index, because no index on `source` covers `Key3`, the first sort column:

```python test-set=2 order=result_sorted_k3_k1
source_k1_index = data_index(source, ["Key1"])

result_sorted_k3_k1 = source.sort(order_by=["Key3", "Key1"])
```

### Aggregate

Without a data index, an [aggregation](../conceptual/aggregations.md) must first group rows by their key values and then calculate on each group. The index lets the engine skip the grouping step and start calculating right away. The following [aggregation](../conceptual/aggregations.md) uses the index because the index's key columns match the [aggregation's](../conceptual/aggregations.md) key columns:

```python test-set=2 order=result_aggregated
source_k1_k2_index = data_index(source, ["Key1", "Key2"])

result_aggregated = source.agg_by(
    [
        agg.sum_(cols=["Sum=Value"]),
        agg.avg(cols=["Avg=Value"]),
        agg.std(cols=["Std=Value"]),
    ],
    by=["Key1", "Key2"],
)
```

## Data index inheritance

A table derived from an indexed table inherits the parent's data indexes when it shares the parent's [row set](../conceptual/table-update-model.md#describing-table-updates) and keeps the indexed key columns unchanged. The results of [`update`](../reference/table-operations/select/update.md), [`view`](../reference/table-operations/select/view.md), and [`update_view`](../reference/table-operations/select/update-view.md) inherit them. On a [static](../conceptual/table-types.md) table, the inherited index lasts only while a table that keeps it is in use. If you stop using the parent table, call [`data_index`](../reference/engine/data-index.md) on the result first to keep the index.

A result doesn't inherit the parent's indexes in these cases:

- The operation creates a new [row set](../conceptual/table-update-model.md#describing-table-updates), as [`where`](../reference/table-operations/filter/where.md), [`sort`](../reference/table-operations/sort/sort.md), and [`head`](../reference/table-operations/filter/head.md) do.
- The operation replaces a key column, as `update("X = X * 2")` does when the index is keyed on `X`.
- The operation is [`select`](../reference/table-operations/select/select.md) on a [refreshing](../conceptual/table-types.md) table, and it copies the key column into memory. A key column that is already in memory, such as one created by [`update`](../reference/table-operations/select/update.md), isn't copied, so the result keeps the index on it.
- The operation is [`select`](../reference/table-operations/select/select.md) on a [static](../conceptual/table-types.md) table whose row keys have gaps, and `select` gives the result a new, flat [row set](../conceptual/table-update-model.md#describing-table-updates). `select` keeps the parent's row set only when it keeps one of the parent's in-memory columns unchanged and the gaps are not so many that it flattens the table first. When it keeps the row set, the result keeps the parent's indexes, including indexes on key columns that `select` copies. If you created the index with [`data_index`](../reference/engine/data-index.md), the result holds the index on a copied key column only weakly, so garbage collection can remove it even while you still use both tables. To keep it, call [`data_index`](../reference/engine/data-index.md) on the result.

The following example shows that the result of [`update`](../reference/table-operations/select/update.md) inherits the index on `Key1`, but the result of [`where`](../reference/table-operations/filter/where.md) doesn't:

```python test-set=2 order=:log
source_k1_index = data_index(source, ["Key1"])

print(has_data_index(source.update("Doubled = Value * 2"), ["Key1"]))  # True
print(has_data_index(source.where("Key2 = 3"), ["Key1"]))  # False
```

A table you [subscribe to from another worker](./use-uris.md) does not inherit that worker's indexes. To still benefit from an index, [filter](./use-filters.md) the table on the worker that publishes it, then subscribe to the filtered result.

## Persist data indexes with Parquet

Deephaven can save data indexes with your data when you [write a table to Parquet files](./data-import-export/parquet-export.md):

- By default, [`write`](../reference/data-import-export/Parquet/writeTable.md) saves every index on the table. [Export to Parquet](./data-import-export/parquet-export.md#optional-arguments) lists the defaults of the other write functions.
- To save only some indexes, pass their key columns in the `index_columns` argument.
- To save none, pass an empty list.
- If you name an index that doesn't exist yet, Deephaven creates a temporary one for the write.

A [static](../conceptual/table-types.md) table read from Parquet files with saved indexes has two kinds of data index, and [`where`](../reference/table-operations/filter/where.md) can use them at different times:

- A file-level data index is the index stored on disk with each file's data. Nothing has to compute it first, so [`where`](../reference/table-operations/filter/where.md) uses it directly to filter that file without loading the entire index into memory. The index's key columns must exactly match the filter's columns. For example, a filter on `Key1` can't use a saved index on `Key1` and `Key2` this way.
- A table-level data index covers the whole table. You create one with [`data_index`](../reference/engine/data-index.md). When you [load static data from a Parquet file](./data-import-export/parquet-import.md), Deephaven also registers a table-level index for each saved index. Registering attaches the index to the table without building it.

[`where`](../reference/table-operations/filter/where.md) never computes a table-level index, so it uses a registered index only after something else computes it. Any of these computes it:

- The first [join](#join), [sort](#sort), [aggregation](#aggregate), or [`where_in`](../reference/table-operations/filter/where-in.md) that can use it, even if that operation then reads the table directly.
- Reading the index's [`table`](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex.table) property.

Calling [`data_index`](../reference/engine/data-index.md) on the table doesn't compute a registered index. It returns the index as is.

> [!NOTE]
> Starting in Deephaven 0.40.0, file-level data indexes speed up [filters](./use-filters.md) other than exact matches. Starting in Deephaven 41.0, table-level data indexes do too.

The following example writes a table to Parquet twice and reads it back after each write:

- The first write names the index key columns. `source` has no indexes yet, so Deephaven creates them temporarily for the write.
- The second write names no index columns, so Deephaven saves every index that exists on `source`.

```python order=:log
from deephaven import empty_table
from deephaven.experimental.data_index import data_index, has_data_index
from deephaven.parquet import read, write

source = empty_table(100_000).update(
    [
        "Timestamp = '2024-04-25T12:00:00Z' + (ii * 1_000_000)",
        "Key1 = ii % 11",
        "Key2 = ii % 47",
        "Key3 = ii % 499",
        "Value = ii",
    ]
)

# Write to disk and specify two sets of index key columns
write(source, path="/data/indexed.parquet", index_columns=[["Key1"], ["Key1", "Key2"]])

# Read the table; its saved indexes are registered but not loaded yet
disk_table = read("/data/indexed.parquet")

# Show that the table loaded from disk has indexes
print(has_data_index(disk_table, ["Key1"]))
print(has_data_index(disk_table, ["Key1", "Key2"]))

# Create two indexes on source
index_key1 = data_index(source, ["Key1"])
index_key1_key2 = data_index(source, ["Key1", "Key2"])

# Write to disk without naming index columns, which saves every index on source
write(source, path="/data/indexed_all.parquet")

# Read the table; its saved indexes are registered but not loaded yet
disk_table_new = read("/data/indexed_all.parquet")

# Show that the table loaded from disk has indexes
print(has_data_index(disk_table_new, ["Key1"]))
print(has_data_index(disk_table_new, ["Key1", "Key2"]))
```

## Partitioning columns as data indexes

A partitioning column is a column whose values come from the directory layout of a partitioned dataset, such as the `Date=2024-01-01` directories in a [key-value partitioned Parquet directory](./data-import-export/parquet-formats.md#key-value-partitioned-directories). When Deephaven reads a partitioned dataset, it creates a data index for each partitioning column. The engine first uses partitioning column values to choose which files to read. After that, it uses the partitioning column indexes like any other data index in query operations.

> [!NOTE]
> Don't create data indexes on partitioning columns, because Deephaven already manages one for each. Calling [`data_index`](../reference/engine/data-index.md) on a partitioning column returns the index Deephaven created. Passing a partitioning column by itself in `index_columns` to [`write_partitioned`](../reference/data-import-export/Parquet/writePartitioned.md) raises an error.

## Performance

A data index can make a query faster or slower. Use the following guidelines to decide whether an index helps:

- A data index is more likely to help when the rows that share a key value are stored near each other in memory. When those rows are scattered, each key's [row set](../conceptual/table-update-model.md#describing-table-updates) breaks into many small ranges, and reading rows through the index jumps around in memory.
- An index pays off when several operations reuse it, because computing it takes time.
- An index helps most when each key value covers many rows, which means the column has few distinct key values (low key cardinality).

The engine skips a usable index in some cases. These are the cases you are most likely to hit, described in [Filter](#filter), [Sort](#sort), and [Natural join](#natural-join):

- [`where`](../reference/table-operations/filter/where.md), [`where_in`](../reference/table-operations/filter/where-in.md), and [`where_not_in`](../reference/table-operations/filter/where-not-in.md) use an index only when, on average, each key value appears in many of the rows being filtered. See [Predicate pushdown](./predicate-pushdown.md) for details.
- A [sort](#sort) skips an index whose key values cover fewer than four rows each, on average, by default.
- A [`natural_join`](../reference/table-operations/join/natural-join.md) of two [static](../conceptual/table-types.md) tables with the default `type` or `EXACTLY_ONE_MATCH` uses the left table's index only if the index has no more rows than the right table.

### Benchmark scripts

The following scripts show how data indexes affect query performance by timing each operation with and without indexes. Performance improves in some cases and gets worse in others.

The first script sets up the tests. It turns off [memoization](../conceptual/query-table-configuration.md#memoization), which would otherwise return cached results for repeated operations and hide their real cost. This setting applies to the whole server. When you finish, restore the previous setting with `jpy.get_type("io.deephaven.engine.table.impl.QueryTable").setMemoizeResults(old_memoize)`.

The script's `add_index` function creates each index before the timed operations run, so the timings don't include the cost of computing the indexes:

```python skip-test
from deephaven.experimental.data_index import data_index, has_data_index
from deephaven import empty_table
from deephaven.table import Table
from typing import Any, Callable
from time import time
import jpy

# Disable memoization for perf testing
old_memoize = jpy.get_type(
    "io.deephaven.engine.table.impl.QueryTable"
).setMemoizeResults(False)


def time_it(name: str, f: Callable[[], Any]) -> tuple[Any, float]:
    """
    Time a function execution.
    """
    start = time()
    rst = f()
    end = time()
    exec_time = end - start
    print(f"{name} took {(exec_time):.4f} seconds.")
    return rst, exec_time


def add_index(t: Table, by: list[str]):
    """
    Add a data index.

    Args:
    - t: Table to add the index to.
    - by: Columns to index on.

    Returns:
    - The index.
    """
    print(f"Adding data index: {by}")

    # data_index computes the index before it returns, so the operations timed later
    # don't include the cost of computing it
    return data_index(t, by)


def run_test(n_i_keys: int, n_j_keys: int, create_idxs: list[bool]) -> list[float]:
    """
    Run a series of performance benchmark tests.

    Args:
    - n_i_keys: Number of unique keys for column I.
    - n_j_keys: Number of unique keys for column J.
    - create_idxs: List of booleans to determine which indexes to create (I, J, and [I, J])
    """
    t = empty_table(100_000_000).update(
        ["I = ii % n_i_keys", "J = ii % n_j_keys", "V = random()"]
    )
    t_lastby = t.last_by(["I", "J"])

    if create_idxs[0]:
        add_index(t, ["I"])
    if create_idxs[1]:
        add_index(t, ["J"])
    if create_idxs[2]:
        add_index(t, ["I", "J"])

    idx_ij = has_data_index(t, ["I", "J"])
    idx_i = has_data_index(t, ["I"])
    idx_j = has_data_index(t, ["J"])
    print(f"Has index: ['I', 'J']={idx_ij} ['I']={idx_i} ['J']={idx_j}")
    ret, t_where = time_it("where", lambda: t.where(["I = 3", "J = 6"]))
    ret, t_countby = time_it("count_by", lambda: t.count_by("Count", ["I", "J"]))
    ret, t_sumby = time_it("sum_by", lambda: t.sum_by(["I", "J"]))
    ret, t_nj = time_it(
        "natural_join", lambda: t.natural_join(t_lastby, ["I", "J"], "VJ = V")
    )

    return [t_where, t_countby, t_sumby, t_nj]
```

Here's a follow-up script that runs each test on low- and high-cardinality data, with and without data indexes. The low-cardinality case has 700 unique `I` and `J` key pairs (100 × 7), and the high-cardinality case has 99,700 (100 × 997):

```python skip-test
from deephaven.column import double_col, string_col
from deephaven import new_table

print("Low cardinality, no data indexes")
times_lc_ni = run_test(n_i_keys=100, n_j_keys=7, create_idxs=[False, False, False])

print("Low cardinality, with data indexes")
times_lc_wi = run_test(n_i_keys=100, n_j_keys=7, create_idxs=[True, True, True])

print("High cardinality, no data indexes")
times_hc_ni = run_test(n_i_keys=100, n_j_keys=997, create_idxs=[False, False, False])

print("High cardinality, with data indexes")
times_hc_wi = run_test(n_i_keys=100, n_j_keys=997, create_idxs=[True, True, True])

results = new_table(
    [
        string_col("Operation", ["where", "count_by", "sum_by", "natural_join"]),
        double_col("TimesLowCardinalityNoIndex", times_lc_ni),
        double_col("TimesLowCardinalityWithIndex", times_lc_wi),
        double_col("TimesHighCardinalityNoIndex", times_hc_ni),
        double_col("TimesHighCardinalityWithIndex", times_hc_wi),
    ]
)
```

To compare the timings visually, plot them. The following [Deephaven Express](/core/plotly/docs/) bar chart groups the four timings for each operation:

```python skip-test
import deephaven.plot.express as dx

fig = dx.bar(
    results,
    x="Operation",
    y=[
        "TimesLowCardinalityNoIndex",
        "TimesLowCardinalityWithIndex",
        "TimesHighCardinalityNoIndex",
        "TimesHighCardinalityWithIndex",
    ],
    barmode="group",
)
```

For each operation, compare its time with and without indexes at the same cardinality, then check the differences against the guidelines at the start of [Performance](#performance).

## Related documentation

- [Table update model](../conceptual/table-update-model.md)
- [Table types](../conceptual/table-types.md)
- [Aggregations](../conceptual/aggregations.md)
- [Liveness scope concept](../conceptual/liveness-scope-concept.md)
- [Query table configuration](../conceptual/query-table-configuration.md)
- [Hierarchical tables](../conceptual/hierarchical-tables.md)
- [Single aggregation](./dedicated-aggregations.md)
- [Multi-aggregation](./combined-aggregations.md)
- [Filter table data](./use-filters.md)
- [Predicate pushdown](./predicate-pushdown.md)
- [Export to Parquet](./data-import-export/parquet-export.md)
- [Import from Parquet](./data-import-export/parquet-import.md)
- [Supported Parquet formats](./data-import-export/parquet-formats.md)
- [Joins: exact and relational](./joins-exact-relational.md)
- [Joins: inexact and range](./joins-timeseries-range.md)
- [Sort table data](./sort.md)
- [Use URIs to share tables](./use-uris.md)
- [Rolling aggregations](./rolling-aggregations.md)
- [Select and create columns](./use-select-view-update.md)
- [Deephaven Express](/core/plotly/docs/)
- [`data_index`](../reference/engine/data-index.md)
- [`has_data_index`](../reference/engine/has-data-index.md)
- [`remove_data_index`](../reference/engine/remove-data-index.md)
- [`agg_by`](../reference/table-operations/group-and-aggregate/aggBy.md)
- [`aj`](../reference/table-operations/join/aj.md)
- [`avg`](../reference/table-operations/group-and-aggregate/AggAvg.md)
- [`count_by`](../reference/table-operations/group-and-aggregate/countBy.md)
- [`double_col`](../reference/table-operations/create/doubleCol.md)
- [`empty_table`](../reference/table-operations/create/emptyTable.md)
- [`exact_join`](../reference/table-operations/join/exact-join.md)
- [`full_outer_join`](../reference/table-operations/join/full-outer-join.md)
- [`head`](../reference/table-operations/filter/head.md)
- [`join`](../reference/table-operations/join/join.md)
- [`last_by`](../reference/table-operations/group-and-aggregate/lastBy.md)
- [`left_outer_join`](../reference/table-operations/join/left-outer-join.md)
- [`multi_join`](../reference/table-operations/join/multi-join.md)
- [`natural_join`](../reference/table-operations/join/natural-join.md)
- [`new_table`](../reference/table-operations/create/newTable.md)
- [`partition_by`](../reference/table-operations/group-and-aggregate/partitionBy.md)
- [`partitioned_agg_by`](../reference/table-operations/group-and-aggregate/partitionedAggBy.md)
- [`raj`](../reference/table-operations/join/raj.md)
- [`range_join`](../reference/table-operations/join/range-join.md)
- [`read`](../reference/data-import-export/Parquet/readTable.md)
- [`rollup`](../reference/table-operations/create/rollup.md)
- [`select`](../reference/table-operations/select/select.md)
- [`select_distinct`](../reference/table-operations/select/select-distinct.md)
- [`sort`](../reference/table-operations/sort/sort.md)
- [`sort_descending`](../reference/table-operations/sort/sort-descending.md)
- [`std`](../reference/table-operations/group-and-aggregate/AggStd.md)
- [`string_col`](../reference/table-operations/create/stringCol.md)
- [`sum_`](../reference/table-operations/group-and-aggregate/AggSum.md)
- [`sum_by`](../reference/table-operations/group-and-aggregate/sumBy.md)
- [`tree`](../reference/table-operations/create/tree.md)
- [`update`](../reference/table-operations/select/update.md)
- [`update_by`](../reference/table-operations/update-by-operations/updateBy.md)
- [`update_view`](../reference/table-operations/select/update-view.md)
- [`view`](../reference/table-operations/select/view.md)
- [`where`](../reference/table-operations/filter/where.md)
- [`where_in`](../reference/table-operations/filter/where-in.md)
- [`where_not_in`](../reference/table-operations/filter/where-not-in.md)
- [`write`](../reference/data-import-export/Parquet/writeTable.md)
- [`write_partitioned`](../reference/data-import-export/Parquet/writePartitioned.md)
- [`DataIndex` Pydoc](/core/pydoc/code/deephaven.experimental.data_index.html#deephaven.experimental.data_index.DataIndex)
- [`NaturalJoinType` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.NaturalJoinType)
